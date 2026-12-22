"""Bounded checker for completed operations on one initially empty register."""
import asyncio
import json
import tempfile
from functools import lru_cache
from time import perf_counter_ns


def witness(history):
    if len(history)>14:
        raise ValueError('Limit is 14 operations')
    before = []
    for i, (start, end, op, value) in enumerate(history):
        if end < start or op not in ('put','get','del'):
            raise ValueError('Invalid operation')
        before.append(sum(1 << j for j, h in enumerate(history) if h[1] < start))

    @lru_cache(None)
    def search(mask, current):
        if mask == (1 << len(history))-1:
            return ()
        for i, (_, _, op, value) in enumerate(history):
            if mask & (1 << i) or before[i] & ~mask:
                continue
            if op == 'get' and value != current:
                continue
            after = current if op=='get' else value if op=='put' else None
            tail = search(mask | (1 << i), after)
            if tail is not None:
                return (i,) + tail
        return None
    return search(0, None)


async def trial():
    from benchmark import Lab, free_ports, ready
    history = []
    with tempfile.TemporaryDirectory() as tmp:
        async with Lab(tmp, free_ports()) as lab:
            await ready(lab)

            async def issue(op, value=''):
                start = perf_counter_ns()
                reply = await lab.command(dict(op=op, key='register', value=value))
                end = perf_counter_ns()
                if 'error' in reply or 'value' not in reply or (op=='put' and reply['value']!=value):
                    raise RuntimeError(reply)
                history.append((start, end, op, reply['value']))

            await issue('put', 'initial')
            for i in range(3):
                await asyncio.gather(issue('put', str(i)), issue('get'), issue('get'))
            await issue('get')
    order = witness(history)
    print(json.dumps(dict(history=history, order=order), indent=2))
    assert order is not None, 'No legal sequential history'


if __name__ == '__main__':
    assert witness([(1,2,'put','a'),(3,4,'get',None)]) is None
    assert witness([(1,4,'put','a'),(2,3,'get',None)]) == (1,0)
    assert witness([(1,2,'put','a'),(3,4,'del',None),(5,6,'get',None)]) == (0,1,2)
    assert witness([(1,5,'put','a'),(2,3,'get','a'),(4,6,'get',None)]) is None
    asyncio.run(trial())
