"""Local multi-process replicated log with per-slot Paxos ballots."""

import multiprocessing as mp
import sqlite3, json, tempfile
from pathlib import Path


def replica(path, pipe):
    db = sqlite3.connect(path)
    db.execute(
        "CREATE TABLE IF NOT EXISTS log(slot INTEGER PRIMARY KEY,promise INTEGER,ballot INTEGER,value TEXT)"
    )
    while True:
        op, slot, b, v = pipe.recv()
        if op == "stop":
            break
        with db:
            promise, accepted, value = db.execute(
                "SELECT promise,ballot,value FROM log WHERE slot=?", (slot,)
            ).fetchone() or (0, 0, None)
            ok = False
            if op == "prepare" and b > promise:
                promise = b
                ok = True
            elif op == "accept" and b >= promise and (accepted != b or value == v):
                promise = accepted = b
                value = v
                ok = True
            if ok:
                db.execute(
                    "REPLACE INTO log VALUES (?,?,?,?)",
                    (slot, promise, accepted, value),
                )
        pipe.send((ok, promise, accepted, value))
    db.close()
    pipe.close()


class Cluster:
    def __init__(self, path):
        self.path = Path(path)
        self.path.mkdir(exist_ok=True, parents=True)
        self.nodes = {}
        self.rows = []
        self.state = {}
        self.slot = 1
        for i in range(3):
            self.start(i)

    def start(self, i):
        if i not in range(3) or i in self.nodes:
            raise ValueError(i)
        client, server = mp.Pipe()
        proc = mp.Process(
            target=replica, args=(self.path / f"{i}.db", server), daemon=True
        )
        proc.start()
        server.close()
        self.nodes[i] = (client, proc)

    def stop(self, i):
        pipe, p = self.nodes.pop(i)
        if p.is_alive():
            pipe.send(("stop", 0, 0, None))
        p.join(2)
        if p.is_alive():
            p.kill()
            p.join()
        pipe.close()

    def close(self):
        for i in list(self.nodes):
            self.stop(i)

    def rpc(self, op, b=0, v=None):
        results = []
        for i, (pipe, p) in self.nodes.items():
            if not p.is_alive():
                continue
            pipe.send((op, self.slot, b, v))
            if not pipe.poll(3):
                raise TimeoutError("restart cluster to recover")
            results.append(pipe.recv())
        if len(results) < 2:
            raise ConnectionError("no majority")
        return results

    def propose(self, command):
        # One serial coordinator. Recover any accepted prefix before new writes.
        while True:
            ballot = max(r[1] for r in self.rpc("inspect")) + 1
            promises = [r for r in self.rpc("prepare", ballot) if r[0]]
            if len(promises) < 2:
                raise ConnectionError("prepare rejected")
            prior = max(promises, key=lambda r: r[2])[3]
            if prior is None and command is None:
                return
            value = prior or json.dumps(command)
            votes = sum(r[0] for r in self.rpc("accept", ballot, value))
            if votes < 2:
                raise ConnectionError("accept rejected")
            op, key, arg = json.loads(value)
            if op == "put":
                self.state[key] = arg
            elif op == "del":
                self.state.pop(key, None)
            self.rows.append(
                [
                    self.slot,
                    ballot,
                    votes,
                    op,
                    key,
                    arg,
                    "recovered" if prior else "new",
                ]
            )
            self.slot += 1
            if prior is None:
                return

    def put(self, key, value):
        self.propose(["put", key, value])

    def delete(self, key):
        self.propose(["del", key, None])

    def get(self, key):
        self.propose(None)
        return self.state.get(key)


def demo():
    with tempfile.TemporaryDirectory() as path:
        c = Cluster(path)
        try:
            for i in range(30):
                if i == 8:
                    c.stop(0)
                if i == 19:
                    c.start(0)
                c.put("pair" + str(i % 6), 100 + i)
            c.delete("pair0")
            rows = c.rows.copy()
        finally:
            c.close()
        c = Cluster(path)
        try:
            c.propose(None)
            return (
                {
                    "Committed": len(rows),
                    "Recovered": len(c.rows),
                    "Live keys": len(c.state),
                    "Replicas": 3,
                },
                {
                    "Write votes": [r[2] for r in rows],
                    "Recovery votes": [r[2] for r in c.rows],
                },
                ["Slot", "Ballot", "Votes", "Operation", "Key", "Value", "Origin"],
                rows + c.rows,
            )
        finally:
            c.close()
