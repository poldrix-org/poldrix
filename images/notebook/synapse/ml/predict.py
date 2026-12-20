"""synapse.ml.predict.MLFlowTransformer (Fabric's PREDICT): score a DataFrame with a registered
MLflow model. Uses the tracking set up by poldrix.mlflow()."""
import os

from pyspark.sql import DataFrame, SparkSession, functions as F

# Up to this many rows are scored in the notebook's own process (one model load, no extra Python
# workers: on one machine with a few GB that's the difference between fitting and not); beyond
# it, a Spark UDF on a couple of partitions.
DRIVER_ROWS = int(os.environ.get("POLDRIX_PREDICT_DRIVER_ROWS", "2000000"))


class MLFlowTransformer:
    def __init__(self, inputCols: list[str], outputCol: str = "prediction", modelName: str = "",
                 modelVersion: int | str = "latest", resultType: str = "double"):
        self.inputCols, self.outputCol = list(inputCols), outputCol
        self.modelName, self.modelVersion, self.resultType = modelName, modelVersion, resultType

    @property
    def uri(self) -> str:
        return f"models:/{self.modelName}/{self.modelVersion}"

    def transform(self, df: DataFrame) -> DataFrame:
        import mlflow
        spark = SparkSession.getActiveSession()
        if df.count() <= DRIVER_ROWS:
            model = mlflow.pyfunc.load_model(self.uri)
            pdf = df.toPandas()
            pdf[self.outputCol] = [float(x) for x in model.predict(pdf[self.inputCols])]
            return spark.createDataFrame(pdf)
        n = int(os.environ.get("POLDRIX_PREDICT_PARTITIONS", "2"))
        if df.rdd.getNumPartitions() > n:
            df = df.coalesce(n)
        udf = mlflow.pyfunc.spark_udf(spark, self.uri, result_type=self.resultType, env_manager="local")
        return df.withColumn(self.outputCol, udf(F.struct(*[F.col(c) for c in self.inputCols])))
