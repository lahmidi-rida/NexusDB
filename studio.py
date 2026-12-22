"""Local process supervisor and browser gateway. The replicas elect their own leader."""
import asyncio
import json
import os
from pathlib import Path
import secrets
import socket
import sys
from time import monotonic

import aiohttp
from aiohttp import web

ROOT = Path(__file__).resolve().parent


class Lab:
    def __init__(self,folder,ports):
        self.folder = Path(folder)
        self.ports = ports
        self.children = {}
        self.token = secrets.token_hex(24)
        self.control = asyncio.Lock()

    async def __aenter__(self):
        self.folder.mkdir(parents=True,exist_ok=True)
        self.client = aiohttp.ClientSession(headers={"X-Cluster":self.token})
        try:
            for i in range(3):
                self.partition(i,False)
                await self.start(i)
        except BaseException:
            await self.__aexit__()
            raise
        return self

    async def __aexit__(self,*args):
        for i in list(self.children):
            await self.stop(i)
        await self.client.close()

    async def start(self,i):
        async with self.control:
            if i in self.children and self.children[i].returncode is None:
                return
            self.children[i] = await asyncio.create_subprocess_exec(
                sys.executable,str(ROOT/"raft.py"),str(i),str(self.folder/f"node-{i}.db"),
                json.dumps(self.ports),env=dict(os.environ,NEXUS_SESSION=self.token),
                stdin=asyncio.subprocess.PIPE)

    def partition(self,i,enabled):
        if i not in range(3):
            raise ValueError(i)
        marker=self.folder/f"node-{i}.isolated"
        if enabled:
            marker.touch()
        else:
            marker.unlink(missing_ok=True)

    async def stop(self,i):
        async with self.control:
            proc = self.children.pop(i,None)
            if proc:
                if proc.returncode is None:
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                await proc.wait()

    async def contact(self,i,message=None):
        base = f"http://127.0.0.1:{self.ports[i]}"
        try:
            request = (self.client.get(base+"/status",timeout=.45) if message is None else
                       self.client.post(base+"/command",json=message,timeout=3))
            async with request as response:
                response.raise_for_status()
                return await response.json()
        except (aiohttp.ClientError,asyncio.TimeoutError,ValueError):
            return None

    async def status(self):
        replies = await asyncio.gather(*(self.contact(i) for i in range(3)))
        return [dict(r or {"id":i,"role":"offline"},port=self.ports[i]) for i,r in enumerate(replies)]

    async def command(self,message):
        started = monotonic()
        nodes = await self.status()
        leaders = [r for r in nodes if r["role"]=="leader" and not r.get("isolated")]
        if not leaders:
            return {"error":"No leader. Two online replicas are required."}
        target = max(leaders,key=lambda r:r["term"])
        answer = await self.contact(target["id"],message)
        if answer is None:
            return {"error":"Connection lost. Verify the key before retrying."}
        return dict(answer,ms=round(1000*(monotonic()-started),2))


def application(folder,ports,port):
    app = web.Application(client_max_size=4096)
    lab = Lab(folder,ports)

    async def lifecycle(app):
        async with lab:
            yield

    async def handle(request):
        if request.host not in (f"127.0.0.1:{port}",f"localhost:{port}"):
            raise web.HTTPForbidden()
        if request.path=="/status":
            return web.json_response(await lab.status(),headers={"Cache-Control":"no-store"})
        if request.method=="GET":
            return web.FileResponse(ROOT/"web"/(request.path[1:] or "index.html"),
                headers={"X-Frame-Options":"DENY"})
        if request.headers.get("Origin","http://"+request.host)!="http://"+request.host or request.content_type!="application/json":
            raise web.HTTPForbidden()
        try:
            data = await request.json()
        except ValueError:
            raise web.HTTPBadRequest()
        if not isinstance(data,dict):
            raise web.HTTPBadRequest()
        if request.path=="/control":
            i,action = data.get("id"),data.get("action")
            if type(i)!=int or i not in range(3) or action not in ("start","stop","isolate","heal"):
                raise web.HTTPBadRequest()
            if action in ("isolate","heal"):
                lab.partition(i,action=="isolate")
                return web.json_response({"ok":True})
            await (lab.start(i) if action=="start" else lab.stop(i))
            return web.json_response({"ok":True})
        key,value = data.get("key"),data.get("value","")
        if (data.get("op") not in ("put","get","del") or not isinstance(key,str)
            or not 1<=len(key.strip())<=64 or not isinstance(value,str) or len(value)>256):
            return web.json_response({"error":"Use a 1–64 character key and up to 256 characters for the value."},status=400)
        reply = await lab.command(dict(op=data["op"],key=key,value=value))
        return web.json_response(reply,status=503 if "error" in reply else 200)

    app.cleanup_ctx.append(lifecycle)
    for route in ["/","/app.js","/style.css","/status"]:
        app.router.add_get(route,handle)
    for route in ["/control","/command"]:
        app.router.add_post(route,handle)
    return app


if __name__=="__main__":
    # Reserve the gateway first so a duplicate launcher cannot open the same stores.
    gateway = socket.socket()
    gateway.bind(("127.0.0.1",8787))
    web.run_app(application(ROOT/"data"/"raft",[8791,8792,8793],8787),sock=gateway,access_log=None)
