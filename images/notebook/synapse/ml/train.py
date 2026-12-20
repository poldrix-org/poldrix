"""synapse.ml.train.ComputeModelStatistics (classification and regression metrics of scored data)."""
from pyspark.sql import DataFrame, SparkSession, functions as F


class ComputeModelStatistics:
    def __init__(self, evaluationMetric: str = "classification", labelCol: str = "label",
                 scoredLabelsCol: str = "prediction", scoresCol: str | None = None):
        self.evaluationMetric = evaluationMetric.lower()
        self.labelCol, self.scoredLabelsCol, self.scoresCol = labelCol, scoredLabelsCol, scoresCol

    def transform(self, df: DataFrame) -> DataFrame:
        spark = SparkSession.getActiveSession()
        if self.evaluationMetric in ("regression", "mse", "rmse", "r2", "mae"):
            return self._regression(spark, df)
        return self._classification(spark, df)

    def _classification(self, spark, df):
        from pyspark.ml.evaluation import BinaryClassificationEvaluator
        from pyspark.ml.linalg import DenseMatrix
        y, p = F.col(self.labelCol).cast("double"), F.col(self.scoredLabelsCol).cast("double")
        counts = {(r[0], r[1]): r[2] for r in df.select(y.alias("y"), p.alias("p")).groupBy("y", "p").count().collect()}
        labels = sorted({k[0] for k in counts} | {k[1] for k in counts})
        n = len(labels)
        # rows: true label, columns: predicted label (SynapseML's layout); DenseMatrix is column-major
        values = [float(counts.get((labels[r], labels[c]), 0)) for c in range(n) for r in range(n)]
        cm = DenseMatrix(n, n, values)
        total = sum(counts.values()) or 1
        correct = sum(v for (a, b), v in counts.items() if a == b)
        row = {"evaluation_type": "Classification", "confusion_matrix": cm, "accuracy": correct / total}
        if n <= 2:
            pos = labels[-1]
            tp = counts.get((pos, pos), 0)
            fp = sum(v for (a, b), v in counts.items() if b == pos and a != pos)
            fn = sum(v for (a, b), v in counts.items() if a == pos and b != pos)
            row["precision"] = tp / (tp + fp) if tp + fp else 0.0
            row["recall"] = tp / (tp + fn) if tp + fn else 0.0
            raw = self.scoresCol or self.scoredLabelsCol
            scored = df.select(y.alias("label"), F.col(raw).cast("double").alias("raw"))
            row["AUC"] = BinaryClassificationEvaluator(rawPredictionCol="raw", labelCol="label",
                                                       metricName="areaUnderROC").evaluate(scored) if n == 2 else 0.0
        else:
            per = []
            for lab in labels:
                tp = counts.get((lab, lab), 0)
                fp = sum(v for (a, b), v in counts.items() if b == lab and a != lab)
                fn = sum(v for (a, b), v in counts.items() if a == lab and b != lab)
                per.append((tp / (tp + fp) if tp + fp else 0.0, tp / (tp + fn) if tp + fn else 0.0))
            row["macro_averaged_precision"] = sum(x[0] for x in per) / n
            row["macro_averaged_recall"] = sum(x[1] for x in per) / n
        return spark.createDataFrame([row])

    def _regression(self, spark, df):
        y, p = F.col(self.labelCol).cast("double"), F.col(self.scoredLabelsCol).cast("double")
        r = df.select(F.avg((y - p) ** 2).alias("mse"), F.avg(F.abs(y - p)).alias("mae"),
                      F.var_pop(y).alias("var")).first()
        mse = r["mse"] or 0.0
        return spark.createDataFrame([{"mean_squared_error": mse, "root_mean_squared_error": mse ** 0.5,
                                       "R^2": 1 - mse / r["var"] if r["var"] else 0.0,
                                       "mean_absolute_error": r["mae"] or 0.0}])
