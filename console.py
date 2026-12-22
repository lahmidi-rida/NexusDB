"""Run only one console per storage directory."""

from engine import Cluster
import shlex, sys

if __name__ == "__main__":
    c = Cluster(sys.argv[1] if len(sys.argv) > 1 else "data")
    try:
        c.propose(None)
        print("put KEY VALUE | get KEY | del KEY | down ID | up ID | status | exit")
        while True:
            try:
                tokens = shlex.split(input("db> "))
                match tokens:
                    case ["put", k, v]:
                        c.put(k, v)
                    case ["del", k]:
                        c.delete(k)
                    case ["get", k]:
                        print(c.get(k))
                    case ["down", i]:
                        c.stop(int(i))
                    case ["up", i]:
                        c.start(int(i))
                    case ["status"]:
                        print("Online", sorted(c.nodes), "Next slot", c.slot)
                    case ["exit"]:
                        break
                    case _:
                        print("Unknown command")
            except (KeyError, ValueError, ConnectionError) as exc:
                print("Rejected", exc)
            except EOFError:
                break
    finally:
        c.close()
