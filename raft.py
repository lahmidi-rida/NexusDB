"""Fixed membership Raft lab. All state transitions run on one event loop per node."""
import asyncio
from pathlib import Path
import json
import os
import random
import sqlite3
import sys
from time import monotonic

import aiohttp
from aiohttp import web

NODES = range(3)
HEARTBEAT = .12
TIMEOUT = .32
BATCH = 64


class Storage:
    """Persist the term, vote, committed prefix and log before acknowledging an RPC."""
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS meta(id INTEGER PRIMARY KEY, term, vote, applied)")
        self.db.execute("CREATE TABLE IF NOT EXISTS entries(pos INTEGER PRIMARY KEY, data TEXT)")
        self.meta = self.db.execute("SELECT term,vote,applied FROM meta").fetchone() or (0,None,0)
        self.log = [[0,"init","",""]] + [
            json.loads(row[0]) for row in self.db.execute("SELECT data FROM entries ORDER BY pos")
        ]

    def save(self, term, vote, commit, start=None):
        with self.db:
            if start is not None:
                self.db.execute("DELETE FROM entries WHERE pos>=?", (start,))
                self.db.executemany("INSERT INTO entries VALUES(?,?)",
                    ((i,json.dumps(self.log[i])) for i in range(start,len(self.log))))
            self.db.execute("REPLACE INTO meta VALUES(1,?,?,?)",(term,vote,commit))


class Node:
    def __init__(self, identity, path, ports, session):
        self.id = identity
        self.peers = [i for i in NODES if i != identity]
        self.ports, self.session = ports, session
        self.isolation = Path(path).with_suffix(".isolated")
        self.store = Storage(path)
        self.term, self.vote, saved = self.store.meta
        self.log = self.store.log
        self.commit = 0
        self.state = {}
        self.apply(saved)
        self.role, self.leader = "follower", None
        self.lock = asyncio.Lock()
        self.reset()

    def reset(self):
        self.deadline = monotonic() + random.uniform(.68,1.18)

    def apply(self, through):
        while self.commit < through:
            self.commit += 1
            _, op, key, value = self.log[self.commit]
            if op == "put":
                self.state[key] = value
            elif op == "del":
                self.state.pop(key,None)

    def save(self, start=None):
        try:
            self.store.save(self.term,self.vote,self.commit,start)
        except sqlite3.Error:
            # Never continue voting with uncertain durable state.
            os._exit(2)

    def follow(self, term):
        self.role, self.leader = "follower", None
        if term > self.term:
            self.term, self.vote = term, None
            self.save()
        self.reset()

    def receive(self, m):
        if m["term"] > self.term:
            self.follow(m["term"])
        no = {"term":self.term,"ok":False}
        if m["term"] < self.term:
            return no
        if m["type"] == "vote":
            if self.vote not in (None,m["sender"]):
                return no
            if (m["last_term"],m["last"]) < (self.log[-1][0],len(self.log)-1):
                return no
            self.vote = m["sender"]
            self.save()
            self.reset()
        else:
            self.follow(m["term"])
            self.leader = m["sender"]
            prev = m["prev"]
            if prev >= len(self.log) or self.log[prev][0] != m["prev_term"]:
                return dict(no, length=len(self.log))
            changed = None
            for pos, entry in enumerate(m["entries"],prev+1):
                if pos >= len(self.log) or self.log[pos] != entry:
                    if pos <= self.commit:
                        return no
                    changed = pos
                    self.log[pos:] = m["entries"][pos-prev-1:]
                    break
            # Only advance through entries proven to match this leader.
            through = min(m["commit"],prev+len(m["entries"]))
            if changed is not None or through > self.commit:
                self.apply(through)
                self.save(changed)
        return {"term":self.term,"ok":True}

    async def rpc(self, peer, message):
        if self.isolation.exists():
            return None
        try:
            url = f"http://127.0.0.1:{self.ports[peer]}/rpc"
            async with self.session.post(url,json=message) as response:
                reply = await response.json()
            if reply["term"] > self.term:
                self.follow(reply["term"])
            return reply
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, KeyError):
            return None

    async def elect(self):
        self.term += 1
        self.vote = self.id
        self.role, self.leader = "candidate", None
        self.reset()
        self.save()
        term = self.term
        ballot = dict(type="vote",sender=self.id,term=term,last=len(self.log)-1,
                      last_term=self.log[-1][0])
        votes = await asyncio.gather(*(self.rpc(p,ballot) for p in self.peers))
        if self.term != term or self.role != "candidate" or not any(v and v["ok"] for v in votes):
            return
        self.role, self.leader = "leader", self.id
        self.next = {p:len(self.log) for p in self.peers}
        self.match = {p:0 for p in self.peers}
        self.last_quorum = monotonic()
        self.log.append([term,"noop","",""])
        self.save(len(self.log)-1)

    async def replicate(self, peer, term):
        start = self.next[peer]
        entries = self.log[start:start+BATCH]
        packet = dict(type="append",sender=self.id,term=term,prev=start-1,
                      prev_term=self.log[start-1][0],entries=entries,commit=self.commit)
        reply = await self.rpc(peer,packet)
        if not reply or self.role!="leader" or self.term!=term:
            return False
        if not reply["ok"]:
            self.next[peer] = max(1,min(start-1,reply.get("length",start)))
            return False
        self.match[peer] = start-1+len(entries)
        self.next[peer] = self.match[peer]+1
        return True

    async def sync(self):
        term = self.term
        replies = await asyncio.gather(*(self.replicate(p,term) for p in self.peers))
        if self.role!="leader" or self.term!=term:
            return False
        if not any(replies):
            if monotonic()-self.last_quorum>1.4:
                self.follow(term)
            return False
        self.last_quorum = monotonic()
        majority = max(self.match.values())  # leader plus one of two peers
        if majority>self.commit and self.log[majority][0]==term:
            self.apply(majority)
            self.save()
        return True

    async def tick(self):
        while True:
            async with self.lock:
                if self.role!="leader" and monotonic()>=self.deadline:
                    await self.elect()
                if self.role=="leader":
                    await self.sync()
            await asyncio.sleep(HEARTBEAT)

    async def command(self, m):
        async with self.lock:
            if self.role!="leader":
                return {"error":"No elected leader here."}
            term = self.term
            # Confirm authority for reads and avoid accepting new writes in isolation.
            if not await self.sync() or self.log[self.commit][0]!=term:
                return {"error":"No current-term quorum. Retry after election."}
            if m["op"]!="get":
                self.log.append([term,m["op"],m["key"],m.get("value","")])
                slot = len(self.log)-1
                self.save(slot)
                if not await self.sync() or self.commit<slot:
                    return {"error":"Write outcome uncertain. Check the key after recovery."}
            return dict(value=self.state.get(m["key"]),commit=self.commit,term=term,leader=self.id)

    def status(self):
        return dict(isolated=self.isolation.exists(),items=list(self.state.items())[:50],id=self.id,role=self.role,term=self.term,leader=self.leader,
                    commit=self.commit,last=len(self.log)-1,keys=len(self.state),
                    tail=[[i,*self.log[i]] for i in range(max(1,len(self.log)-9),len(self.log))][::-1])


async def serve(identity,path,ports):
    secret = os.environ["NEXUS_SESSION"]
    headers = {"X-Cluster":secret}
    timeout = aiohttp.ClientTimeout(total=TIMEOUT)
    async with aiohttp.ClientSession(headers=headers,timeout=timeout) as session:
        node = Node(identity,path,ports,session)

        async def handle(request):
            if request.headers.get("X-Cluster")!=secret:
                raise web.HTTPForbidden()
            if request.path=="/status":
                return web.json_response(node.status())
            message = await request.json()
            if request.path=="/rpc":
                if node.isolation.exists():
                    raise web.HTTPServiceUnavailable()
                return web.json_response(node.receive(message))
            return web.json_response(await node.command(message))

        app = web.Application()
        app.router.add_get("/status",handle)
        app.router.add_post("/rpc",handle)
        app.router.add_post("/command",handle)
        runner = web.AppRunner(app,access_log=None)
        await runner.setup()
        await web.TCPSite(runner,"127.0.0.1",ports[identity]).start()
        await node.tick()


if __name__=="__main__":
    import threading
    def watch_parent():
        sys.stdin.buffer.read()
        os._exit(0)
    threading.Thread(target=watch_parent, daemon=True).start()
    asyncio.run(serve(int(sys.argv[1]),sys.argv[2],json.loads(sys.argv[3])))
