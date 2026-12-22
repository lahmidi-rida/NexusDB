# Could one register explain these concurrent replies?

## Implemented

The checker searches sequential orders consistent with each operation’s start and finish time. It tracks a single initially empty register and memoizes explored states. The trial launches three independent local replicas and mixes reads and writes to one key. The order array references zero-based rows in the history.

## Run from this directory

Use Python 3.11+ with aiohttp.

```sh
python study.py
```

Call `witness([(1, 4, "put", "a"), (2, 3, "get", None)])` in study.py’s module. Tuples contain start, end, operation and value. Equal endpoints count as overlapping. None as the function result means no order exists.

## Recorded findings

The recorded run admitted a valid order. A legal ordering is evidence for this history only. The search is bounded at 14 completed operations and assumes successful writes. Timeouts and partial failures require another model.

## Tested and unverified

All ten earlier tests passed, including failover and partition recovery. Separate fixtures rejected a stale read and an impossible read sequence while allowing a read that overlaps a write and a read after deletion.

Inspect [the implementation](study.py) and [the recorded output](study.json). This study is a separate command-line entry point. The original dashboard does not run it.

## Proposed only

Add unknown write outcomes, randomized fault schedules and automatic shrinking of failing traces.
