"""The process apart.py keeps for making notebooks' pages: run as a program, with a limit on its memory and nothing of Studio's in its
environment. Jobs come in and pages go out over its standard input and output."""
import os
import pickle
import struct
import sys


def _serve(memory: int):
    import resource
    resource.setrlimit(resource.RLIMIT_AS, (memory, memory))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    try:                                                   # (if the container's memory runs out: this one, not Studio)
        with open("/proc/self/oom_score_adj", "w") as f:
            f.write("1000")
    except OSError:
        pass
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    came, out = sys.stdin.buffer, os.fdopen(os.dup(1), "wb")
    os.dup2(2, 1)                                          # (what a library prints isn't an answer)
    from app import runoutput
    out.write(b"here")
    out.flush()
    while len(head := came.read(8)) == 8:
        what, raw, k = pickle.loads(came.read(struct.unpack(">Q", head)[0]))                     # noqa: S301 — (from Studio)
        try:
            ok, said = 1, getattr(runoutput, what)(raw, **k).encode("utf-8", "replace")
        except MemoryError:                                # (what it holds goes with it)
            return
        except RecursionError:
            ok, said = 0, b"its cells are nested too deep"
        except Exception as e:                             # noqa: BLE001 — not a notebook
            ok, said = 0, f"{type(e).__name__}: {str(e)[:300]}".encode()
        del raw
        out.write(struct.pack(">BQ", ok, len(said)) + said)
        out.flush()


if __name__ == "__main__":
    _serve(int(sys.argv[1]))                                # (bytes of address space: boxes.memory)
