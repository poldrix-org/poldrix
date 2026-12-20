"""One call of a user data function: its own process, its own user (runner.py). The call comes in as the
first line on stdin; what it says goes out as JSON lines on the original stdout: {"sql"…} (answered on
stdin), then {"result" | "error", "log"}."""
import os
import resource
import sys


def main():
    timeout = int(sys.argv[1])
    os.umask(0o077)
    os.chdir(os.environ["HOME"])                         # (its own directory: only this user may enter it)
    for what, n in ((resource.RLIMIT_CPU, timeout + 5), (resource.RLIMIT_AS, 1 << 30), (resource.RLIMIT_FSIZE, 64 << 20),
                    (resource.RLIMIT_NPROC, 64), (resource.RLIMIT_NOFILE, 256), (resource.RLIMIT_CORE, 0)):
        resource.setrlimit(what, (n, n))
    try:                                                 # out of memory: this process, not the runner
        with open("/proc/self/oom_score_adj", "w") as f:
            f.write("1000")
    except OSError:
        pass
    import json
    say, hear = os.fdopen(os.dup(1), "w", encoding="utf-8"), os.fdopen(os.dup(0), "r", encoding="utf-8")
    null = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(null, fd)
    call = json.loads(hear.readline())

    class Log:
        encoding, text, full = "utf-8", "", False

        def write(self, s):
            if len(self.text) < 50_000:
                self.text += str(s)[:50_000 - len(self.text)]
            elif not self.full:
                self.full, self.text = True, self.text + "\n… (the rest isn't kept)"
            return len(s)

        def flush(self):
            pass

        def isatty(self):
            return False
    log = sys.stdout = sys.stderr = Log()

    def send(d):
        say.write(json.dumps(d, ensure_ascii=True, allow_nan=False) + "\n")
        say.flush()

    import threading
    lock = threading.Lock()

    def ask(d):
        with lock:
            send(d)
            line = hear.readline()
        if not line:
            raise RuntimeError("the call has ended")
        return json.loads(line)

    sys.path.insert(0, "/opt/fn/lib")
    pk = "/opt/poldrix-packages"                           # approved packages (Studio's apppackages.py; read-only): after the image's own,
    if os.path.isdir(pk):                                # so none replaces pandas, numpy or fabric
        sys.path.extend(sorted(os.path.join(pk, x) for x in os.listdir(pk) if not x.startswith(".")))
    import fabric.functions as fn
    fn._ask, fn._context, fn._connections = ask, call.get("context") or {}, list(call.get("connections") or [])
    try:
        result = run(fn, call)
        out = {"result": result}
        size = len(json.dumps(out, ensure_ascii=True, allow_nan=False))
        if size > 1_000_000:
            out = {"error": f"The result is too large ({size:,} bytes; 1,000,000 at most): return less, or write it to a table."}
    except fn.UserThrownError as e:
        out = {"error": e.message[:2000] or "failed", "properties": {str(k)[:100]: str(v)[:500] for k, v in list(e.properties.items())[:20]}}
    except MemoryError:
        out = {"error": "Out of memory (1 GB per call)."}
    except BaseException as e:                           # noqa: BLE001 — the author's code
        out = {"error": explain(e)}
    send({**out, "log": log.text})
    say.flush()
    os._exit(0)


def explain(e) -> str:
    import traceback
    name = type(e).__name__
    where = [f for f in traceback.extract_tb(e.__traceback__) if f.filename == "function.py"]
    line = getattr(e, "lineno", None) if isinstance(e, SyntaxError) else where[-1].lineno if where else None
    text = str(e) if name in ("SqlError", "BadArgument") else f"{name}: {e}" if str(e) else name
    return text[:2000] + (f" (line {line})" if line else "")


class BadArgument(Exception):
    pass


def run(fn, call):
    import types
    mod = types.ModuleType("function")
    mod.__file__ = "function.py"
    sys.modules["function"] = mod
    exec(compile(call["source"], "function.py", "exec"), mod.__dict__)
    f = next((u.functions[call["function"]] for u in mod.__dict__.values()
              if isinstance(u, fn.UserDataFunctions) and call["function"] in u.functions), None)
    if f is None:
        raise BadArgument(f"There's no function {call['function']} in this file.")
    import asyncio
    import inspect
    r = f(**arguments(f, call.get("args") or {}))
    if inspect.iscoroutine(r):
        r = asyncio.run(r)
    return plain(r)


def arguments(f, args: dict) -> dict:
    import inspect
    given = getattr(f, "_poldrix_given", {})
    sig, out = inspect.signature(f), {}
    params = {n: p for n, p in sig.parameters.items() if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)}
    more = [a for a in args if a not in params or a in given]
    if more:
        raise BadArgument(f"{f.__name__} has no parameter {', '.join(map(str, more))[:200]} (it has: {', '.join(p for p in params if p not in given) or 'none'}).")
    for n, p in params.items():
        if n in given:
            out[n] = given[n]()
        elif n in args:
            out[n] = convert(n, args[n], p.annotation)
        elif p.default is p.empty:
            raise BadArgument(f"{f.__name__} needs {n}.")
    return out


def convert(name, v, ann):
    """A JSON value as the type the function asks for."""
    import datetime
    import inspect
    import types
    import typing
    if ann is inspect.Parameter.empty or ann is typing.Any or isinstance(ann, str):
        return v
    org = typing.get_origin(ann)
    if org in (typing.Union, types.UnionType):
        kinds = typing.get_args(ann)
        if v is None and type(None) in kinds:
            return None
        ann = next((k for k in kinds if k is not type(None)), ann)
        org = typing.get_origin(ann)
    ann = org or ann
    try:
        if ann is bool:
            if isinstance(v, str) and v.strip().lower() in ("true", "false"):
                return v.strip().lower() == "true"
            if isinstance(v, bool):
                return v
            raise ValueError
        if ann is int:
            if isinstance(v, bool) or (isinstance(v, float) and v != int(v)):
                raise ValueError
            return int(v)
        if ann is float:
            if isinstance(v, bool):
                raise ValueError
            return float(v)
        if ann is str:
            if isinstance(v, (dict, list)) or v is None:
                raise ValueError
            return v if isinstance(v, str) else str(v)
        if ann is datetime.datetime:
            return datetime.datetime.fromisoformat(v)
        if ann is datetime.date:
            return datetime.date.fromisoformat(v)
        if ann in (list, dict):
            if isinstance(v, str):
                import json
                v = json.loads(v)
            if not isinstance(v, ann):
                raise ValueError
            return v
        if ann in (set, tuple):
            return ann(v)
        if getattr(ann, "__name__", "") == "DataFrame":
            import pandas
            return pandas.DataFrame(v)
    except (ValueError, TypeError, OverflowError):
        raise BadArgument(f"{name} should be {getattr(ann, '__name__', ann)}, not {str(v)[:80]!r}.") from None
    return v


def plain(v, depth=0):
    """What a function returned, as JSON."""
    import datetime
    import decimal
    import math
    if depth > 30:
        raise BadArgument("The result is nested too deep.")
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v if math.isfinite(v) else None
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, (datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, dict):
        return {str(k): plain(x, depth + 1) for k, x in v.items()}
    if isinstance(v, (list, tuple, set, frozenset)):
        return [plain(x, depth + 1) for x in v]
    if hasattr(v, "to_dict") and hasattr(v, "columns"):  # a DataFrame
        return [plain(r, depth + 1) for r in v.astype(object).where(v.notna(), None).to_dict("records")]
    if hasattr(v, "model_dump"):                         # a pydantic model
        return plain(v.model_dump(), depth + 1)
    if hasattr(v, "tolist"):                             # numpy, a Series
        return plain(v.tolist(), depth + 1)
    raise BadArgument(f"A function can't return a {type(v).__name__}: return text, numbers, lists, dicts or a DataFrame.")


if __name__ == "__main__":
    main()
