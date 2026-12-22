import asyncio
import tempfile
import unittest
from aiohttp import ClientSession, web
from studio import application
from benchmark import free_ports


class Web(unittest.IsolatedAsyncioTestCase):
    async def test_gateway(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        ports = free_ports()
        port = free_ports()[0]
        while port in ports:
            port = free_ports()[0]
        runner = web.AppRunner(application(tmp,ports,port))
        self.addAsyncCleanup(runner.cleanup)
        await runner.setup()
        await web.TCPSite(runner,"127.0.0.1",port).start()
        async with ClientSession(base_url=f"http://127.0.0.1:{port}") as client:
            for path in ["/","/style.css","/app.js"]:
                async with client.get(path) as response:
                    self.assertEqual(response.status,200)
                    self.assertGreater(len(await response.read()),500)
            for _ in range(100):
                async with client.get("/status") as response:
                    nodes = await response.json()
                if all(n.get("commit",0)>0 for n in nodes):
                    break
                await asyncio.sleep(.1)
            async with client.post("/command",json=dict(op="put",key="x",value="active")) as response:
                self.assertEqual((await response.json())["value"],"active")
            async with client.post("/command",json=dict(op="bad",key="x")) as response:
                self.assertEqual(response.status,400)
            async with client.post("/control",headers={"Origin":"https://example.org"},
                                   json=dict(action="stop",id=0)) as response:
                self.assertEqual(response.status,403)
            for action in ["stop","start"]:
                async with client.post("/control",json=dict(action=action,id=0)) as response:
                    self.assertEqual(response.status,200)
