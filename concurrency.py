"""Finite multi-client trial on an isolated local replica set."""
import asyncio, json, tempfile, time
from benchmark import Lab, ready, free_ports

async def run():
    with tempfile.TemporaryDirectory() as tmp:
        async with Lab(tmp,free_ports()) as lab:
            await ready(lab)
            async def writer(i):
                for j in range(20):
                    reply=await lab.command(dict(op='put',key=f'{i}-{j}',value=str(j)))
                    if reply.get('value')!=str(j):
                        raise RuntimeError(reply)
            start=time.perf_counter()
            await asyncio.gather(*(writer(i) for i in range(4)))
            elapsed=time.perf_counter()-start
            state=await ready(lab)
            assert state['keys']==80
            return dict(clients=4,keys=80,seconds=elapsed,writes_per_second=80/elapsed)

if __name__=='__main__':
    print(json.dumps(asyncio.run(run()),indent=2))
