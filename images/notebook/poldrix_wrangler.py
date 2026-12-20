"""Kernel side of Studio's Data Wrangler (the notebook shell runs these silently through the
bridge and reads the JSON they print).

    frames()                      -> the DataFrames in the notebook: pandas, Spark, polars
    profile(name, code, sample)   -> a sample of one, with `code` (pandas, from Studio's step list)
                                     applied: columns (type, missing, distinct, range or top values),
                                     the first rows, or the error a step raised

Nothing here changes the notebook's variables: the steps run on a copy of a sample. The code
Studio adds to the notebook at the end does the real work (pandas or PySpark, like the original).
"""
import json
import math

MAX_ROWS = 100


def _ns() -> dict:
    from IPython import get_ipython
    ip = get_ipython()
    return ip.user_ns if ip is not None else {}


def _kind(v) -> str | None:
    mod = type(v).__module__ or ""
    name = type(v).__name__
    if name == "DataFrame" and mod.startswith("pandas"):
        return "pandas"
    if name == "DataFrame" and mod.startswith("pyspark"):
        return "spark"
    if name == "DataFrame" and mod.startswith("polars"):
        return "polars"
    return None


def frames() -> None:
    out = []
    for k, v in list(_ns().items()):
        if k.startswith("_"):
            continue
        kind = _kind(v)
        if not kind:
            continue
        try:
            shape = list(v.shape) if kind != "spark" else [None, len(v.columns)]
        except Exception:
            shape = [None, None]
        out.append({"name": k, "kind": kind, "shape": shape})
    print(json.dumps(sorted(out, key=lambda x: x["name"])))


def _sample(v, kind: str, n: int):
    if kind == "spark":
        return v.limit(n).toPandas()
    if kind == "polars":
        return v.head(n).to_pandas()
    return v.head(n).copy()


def _plain(x):
    if x is None:
        return None
    try:
        if isinstance(x, float) and (math.isnan(x) or math.isinf(x)):
            return None
    except TypeError:
        pass
    if isinstance(x, (bool, int, str)):
        return x
    if isinstance(x, float):
        return round(x, 6)
    try:
        import pandas as pd
        if pd.isna(x):
            return None
    except (TypeError, ValueError):
        pass
    return str(x)


def _column(s) -> dict:
    import pandas as pd
    info = {"name": str(s.name), "dtype": str(s.dtype), "missing": int(s.isna().sum())}
    try:
        info["distinct"] = int(s.nunique(dropna=True))
    except TypeError:                       # unhashable values (lists, dicts)
        info["distinct"] = None
    if pd.api.types.is_numeric_dtype(s) and not pd.api.types.is_bool_dtype(s):
        d = s.dropna()
        if len(d):
            info.update(min=_plain(d.min()), max=_plain(d.max()), mean=_plain(float(d.mean())))
    elif pd.api.types.is_datetime64_any_dtype(s):
        d = s.dropna()
        if len(d):
            info.update(min=str(d.min()), max=str(d.max()))
    else:
        try:
            top = s.dropna().astype(str).value_counts().head(3)
            info["top"] = [[str(k), int(v)] for k, v in top.items()]
        except Exception:
            pass
    return info


def profile(name: str, code: str = "", sample: int = 5000) -> None:
    v = _ns().get(name)
    kind = _kind(v)
    if not kind:
        print(json.dumps({"error": f"{name} isn't a DataFrame (any more)."}))
        return
    try:
        df = _sample(v, kind, int(sample))
    except Exception as e:                  # noqa: BLE001
        print(json.dumps({"error": f"Couldn't read a sample: {type(e).__name__}: {e}"}))
        return
    before = list(df.shape)
    error = None
    if code.strip():
        import numpy as np
        import pandas as pd
        env = {"pd": pd, "np": np, "df": df}
        try:
            exec(compile(code, "<data wrangler>", "exec"), env)   # noqa: S102 — Studio's generated steps, on a copy
            df = env["df"]
        except Exception as e:              # noqa: BLE001
            error = f"{type(e).__name__}: {e}"
    head = df.head(MAX_ROWS)
    rows = [[_plain(x) for x in r] for r in head.itertuples(index=False, name=None)]
    print(json.dumps({"kind": kind, "sample": before, "shape": list(df.shape), "error": error,
                      "columns": [_column(df[c]) for c in df.columns], "rows": rows}, default=str))
