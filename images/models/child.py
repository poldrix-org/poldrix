"""One loaded model (runner.py): its own process and user, limits; reads {"rows": [...]} lines, answers {"predictions"} or
{"error"}. Loading a model unpickles it (runs its code): that's why it's here, with no network and nothing else to reach."""
import json
import os
import resource
import sys


def main():
    path, mem = sys.argv[1], int(sys.argv[2])
    os.umask(0o077)                                       # (what it writes is its own: nobody else's model reads it)
    os.chdir(path)
    for what, n in ((resource.RLIMIT_AS, mem), (resource.RLIMIT_NPROC, 16), (resource.RLIMIT_NOFILE, 512), (resource.RLIMIT_CORE, 0),
                    (resource.RLIMIT_FSIZE, 64 << 20)):
        resource.setrlimit(what, (n, n))
    try:
        with open("/proc/self/oom_score_adj", "w") as f:
            f.write("1000")
    except OSError:
        pass
    say, hear = os.fdopen(os.dup(1), "w", encoding="utf-8"), os.fdopen(os.dup(0), "r", encoding="utf-8")
    null = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(null, fd)
    try:
        import mlflow.pyfunc
        import pandas as pd
        model = mlflow.pyfunc.load_model(path)
        sig = model.metadata.signature
        cols = [c.name for c in sig.inputs.inputs] if sig and sig.inputs else None
        kinds = {c.name: getattr(getattr(c, "type", None), "name", "") for c in sig.inputs.inputs} if sig and sig.inputs else {}
        say.write(json.dumps({"loaded": True, "inputs": cols}) + "\n"); say.flush()
    except Exception as e:                                # noqa: BLE001
        say.write(json.dumps({"error": f"The model didn't load: {type(e).__name__}: {str(e)[:400]}"}) + "\n"); say.flush()
        return
    for line in hear:
        try:
            rows = json.loads(line)["rows"]
            df = pd.DataFrame(rows)
            if cols:
                missing = [c for c in cols if c not in df.columns]
                if missing:
                    raise ValueError(f"missing input column(s): {', '.join(missing)}")
                df = df[cols]
                for c, k in kinds.items():                # (JSON says 3 where the model wants 3.0: its types, as its signature says)
                    if k in ("double", "float"):
                        df[c] = pd.to_numeric(df[c], errors="raise").astype("float64" if k == "double" else "float32")
                    elif k in ("long", "integer") and pd.api.types.is_float_dtype(df[c]) and (df[c].dropna() % 1 == 0).all():
                        df[c] = df[c].astype("int64" if k == "long" else "int32")
            out = model.predict(df)
            if hasattr(out, "tolist"):
                out = out.tolist()
            elif hasattr(out, "to_dict"):
                out = out.to_dict(orient="records")
            say.write(json.dumps({"predictions": out}, default=str) + "\n")
        except Exception as e:                            # noqa: BLE001
            say.write(json.dumps({"error": f"{type(e).__name__}: {str(e)[:400]}"}) + "\n")
        say.flush()


if __name__ == "__main__":
    main()
