"""Repeatable process-failure experiment in an isolated temporary directory."""
import asyncio
import json
import platform
import socket
import statistics
import tempfile
from time import monotonic

from studio import Lab


def free_ports():
    with_socket = [socket.socket() for _ in range(3)]
    try:
        for s in with_socket:
            s.bind(("127.0.0.1",0))
        return [s.getsockname()[1] for s in with_socket]
    finally:
        for s in with_socket:
            s.close()


async def ready(lab,online=3,timeout=12):
    end = monotonic()+timeout
    while monotonic()<end:
        nodes = [r for r in await lab.status() if r["role"]!="offline"]
        leaders = [r for r in nodes if r["role"]=="leader"]
        if (len(nodes)==online and len(leaders)==1 and leaders[0]["commit"]>0
            and all(r["commit"]==r["last"]==leaders[0]["commit"]
                    and r["term"]==leaders[0]["term"] and r["tail"]==leaders[0]["tail"] for r in nodes)):
            return leaders[0]
        await asyncio.sleep(.05)
    raise TimeoutError(f"Cluster failed to converge: {nodes}")


async def run(count=100):
    result = dict(system=platform.system(),python=platform.python_version(),writes=count)
    with tempfile.TemporaryDirectory() as directory:
        ports = free_ports()
        async with Lab(directory,ports) as lab:
            leader = await ready(lab)
            times = []
            for i in range(count):
                r = await lab.command(dict(op="put",key=f"item-{i}",value=str(i)))
                if r.get("value")!=str(i):
                    raise RuntimeError(r)
                times.append(r["ms"])
            result.update(median_ms=round(statistics.median(times),3),
                          p95_ms=sorted(times)[int(.95*count+.99999)-1],samples_ms=times)
            start = monotonic()
            await lab.stop(leader["id"])
            new = await ready(lab,2)
            write = await lab.command(dict(op="put",key="after",value="elected"))
            if write.get("value")!="elected" or new["term"]<=leader["term"]:
                raise RuntimeError("Failover failed")
            result["failover_to_write_ms"] = round(1000*(monotonic()-start),1)
            other = next(i for i in range(3) if i not in (leader["id"],new["id"]))
            await lab.stop(other)
            rejected = await lab.command(dict(op="put",key="blocked",value="never"))
            if "error" not in rejected:
                raise RuntimeError("Minority write succeeded")
            result["minority_error"] = rejected["error"]
            await lab.start(leader["id"])
            await lab.start(other)
            await ready(lab)
            result["caught_up"] = True
        async with Lab(directory,ports) as lab:
            await ready(lab)
            expected = {f"item-{i}":str(i) for i in range(count)}
            expected.update(after="elected",blocked=None)
            for key,value in expected.items():
                r = await lab.command(dict(op="get",key=key))
                if "error" in r or r["value"]!=value:
                    raise RuntimeError(f"Recovery mismatch for {key}")
            result["verified_after_restart"] = len(expected)-1
    return result


if __name__=="__main__":
    print(json.dumps(asyncio.run(run()),indent=2))
