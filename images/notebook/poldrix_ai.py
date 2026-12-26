"""AI functions in notebooks (Fabric's names): df.ai / series.ai on pandas and df.ai on Spark.

    df["summary"]  = df["text"].ai.summarize()
    df["kind"]     = df["text"].ai.classify("question", "complaint", "praise")
    df["feeling"]  = df["text"].ai.analyze_sentiment()
    df[["city", "product"]] = df["text"].ai.extract("city", "product")
    df["nl"]       = df["text"].ai.translate("Dutch")
    df["clean"]    = df["text"].ai.fix_grammar()
    df["reply"]    = df["text"].ai.generate_response("Write a friendly one-sentence reply.")
    spark_df.ai.classify(labels=["a", "b"], input_col="text", output_col="kind")

They run on the platform's model as the person, one text at a time; the same text is asked once. A
text that can't be answered becomes None (with a warning). At most MAX_TEXTS different texts a call.
"""
import os
import sys
import time
import warnings

MAX_TEXTS = int(os.environ.get("POLDRIX_AI_MAX_TEXTS", "1000"))
BATCH = 10


def run(function: str, texts, **options) -> list:
    """One value per text (None for an empty text, or one that failed)."""
    import requests
    import poldrix
    texts = [None if t is None or type(t).__name__ in ("NAType", "NaTType") or (isinstance(t, float) and t != t) else str(t) for t in texts]
    todo = list(dict.fromkeys(t for t in texts if t is not None and t.strip()))
    if todo:
        try:
            import poldrix_runrecord
            poldrix_runrecord.ai_used(function, options)
        except ImportError:
            pass
    if len(todo) > MAX_TEXTS:
        raise ValueError(f"{len(todo)} different texts; at most {MAX_TEXTS} per call (take a part, e.g. .head({MAX_TEXTS}))")
    done, failed, shown = {}, [], time.time()
    for i in range(0, len(todo), BATCH):
        part = todo[i:i + BATCH]
        r = requests.post(f"{poldrix.STUDIO_URL}/api/v1/ai/functions", timeout=900, headers={"Authorization": f"Bearer {poldrix.token()}"},
                          json={"function": function, "texts": part, "options": options})
        if r.status_code != 200:
            try:
                msg = r.json().get("detail", r.text)
            except ValueError:
                msg = r.text
            raise RuntimeError(f"AI functions: {str(msg)[:300]}")
        for t, x in zip(part, r.json()["results"]):
            done[t] = x.get("value")
            if x.get("error"):
                failed.append((t, x["error"]))
        if len(todo) > 2 * BATCH and time.time() - shown > 15:
            print(f"{i + len(part)} of {len(todo)} texts", flush=True)
            shown = time.time()
    if failed:
        warnings.warn(f"{len(failed)} of {len(todo)} texts have no answer (None); the first: {failed[0][1]}", stacklevel=4)
    return [done.get(t) for t in texts]


class _Functions:
    """The functions, over whatever _apply does with one."""
    def summarize(self, instructions: str = "", **k):
        return self._apply("summarize", {"instructions": instructions}, **k)

    def classify(self, *labels, **k):
        labels = [*(labels[0] if len(labels) == 1 and isinstance(labels[0], (list, tuple)) else labels), *k.pop("labels", [])]
        return self._apply("classify", {"labels": labels}, **k)

    def analyze_sentiment(self, **k):
        return self._apply("sentiment", {}, **k)

    def extract(self, *fields, **k):
        fields = [*(fields[0] if len(fields) == 1 and isinstance(fields[0], (list, tuple)) else fields), *k.pop("labels", [])]
        return self._apply("extract", {"fields": fields}, **k)

    def translate(self, to_lang: str = "", **k):
        return self._apply("translate", {"to": to_lang}, **k)

    def fix_grammar(self, **k):
        return self._apply("fix_grammar", {}, **k)

    def generate_response(self, prompt: str, **k):
        return self._apply("generate", {"prompt": prompt}, **k)


class SeriesAI(_Functions):
    def __init__(self, s):
        self._s = s

    def _apply(self, function, options):
        import pandas as pd
        out = run(function, self._s.tolist(), **options)
        if function == "extract":
            return pd.DataFrame([v or {} for v in out], index=self._s.index, columns=options["fields"])
        return pd.Series(out, index=self._s.index, name=self._s.name, dtype="object")


class FrameAI:
    """df.ai.generate_response(prompt): for every row, all its columns (or the prompt's {column} filled in)."""
    def __init__(self, df):
        self._df = df

    def generate_response(self, prompt: str, is_prompt_template: bool = False):
        import pandas as pd
        rows = self._df.to_dict("records")
        if is_prompt_template:
            texts, p = [prompt.format(**r) for r in rows], "Do what the text asks."
        else:
            texts, p = ["\n".join(f"{k}: {v}" for k, v in r.items()) for r in rows], prompt
        return pd.Series(run("generate", texts, prompt=p), index=self._df.index, dtype="object")


class SparkAI(_Functions):
    def __init__(self, df):
        self._df = df

    def _apply(self, function, options, input_col=None, output_col=None, **_):
        from pyspark.sql import functions as F, types as T
        df = self._df
        texts = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
        input_col = input_col or (texts[0] if len(texts) == 1 else None)
        if input_col not in df.columns:
            raise ValueError(f"say which column: input_col= (one of {', '.join(df.columns)})")
        got = [r[0] for r in df.select(F.col(input_col).cast("string")).where(F.col(input_col).isNotNull()).distinct().limit(MAX_TEXTS + 1).collect()]
        out = run(function, got, **options)
        fields = options["fields"] if function == "extract" else None
        names = fields or [output_col or {"summarize": "summary", "classify": "label", "sentiment": "sentiment", "translate": "translation",
                                          "fix_grammar": "corrected", "generate": "response"}[function]]
        rows = [(t, *([(v or {}).get(f) for f in fields] if fields else [v])) for t, v in zip(got, out)]
        key = "_ai_text"
        schema = T.StructType([T.StructField(key, T.StringType())] + [T.StructField(n, T.StringType()) for n in names])
        answers = df.sparkSession.createDataFrame(rows, schema)
        keep = df.drop(*[n for n in names if n != input_col])
        return keep.join(F.broadcast(answers), F.col(input_col).cast("string") == F.col(key), "left").drop(key)


def _pandas():
    import pandas as pd
    if not hasattr(pd.Series, "ai"):
        pd.api.extensions.register_series_accessor("ai")(SeriesAI)
        pd.api.extensions.register_dataframe_accessor("ai")(FrameAI)


def _spark():
    from pyspark.sql import DataFrame
    if not hasattr(DataFrame, "ai"):
        DataFrame.ai = property(SparkAI)


class _AfterImport:
    """Adds .ai once pandas or pyspark.sql has been imported, without importing them itself."""
    what = {"pandas": _pandas, "pyspark.sql": _spark}

    def find_spec(self, name, path=None, target=None):
        if name not in self.what:
            return None
        add = self.what.pop(name)
        for f in sys.meta_path:
            if f is self or not hasattr(f, "find_spec"):
                continue
            spec = f.find_spec(name, path, target)
            if spec is not None and spec.loader is not None:
                orig = spec.loader.exec_module

                def exec_module(module):
                    orig(module)
                    try:
                        add()
                    except Exception as e:               # noqa: BLE001 — never in the way of the import
                        warnings.warn(f"AI functions aren't available: {e}")
                spec.loader.exec_module = exec_module
                return spec
        return None


def install():
    for name, add in list(_AfterImport.what.items()):
        if name in sys.modules:
            _AfterImport.what.pop(name)
            add()
    if not any(isinstance(f, _AfterImport) for f in sys.meta_path):
        sys.meta_path.insert(0, _AfterImport())
