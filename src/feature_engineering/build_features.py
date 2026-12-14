"""PySpark MLlib feature engineering pipeline for AcademicPath."""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    HashingTF,
    IDF,
    OneHotEncoder,
    RegexTokenizer,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import GOLD_DIR, ensure_runtime_dirs
from src.spark_session import get_spark_session


def build_ml_features(spark: SparkSession | None = None) -> DataFrame:
    """Build scaled feature vectors from Gold catalogue_unifie using PySpark MLlib."""
    ensure_runtime_dirs()
    own_spark = spark is None
    if spark is None:
        spark = get_spark_session("AcademicPath-Features")

    df = spark.read.parquet(str(GOLD_DIR / "catalogue_unifie"))

    # Combine descriptive text columns for TF-IDF representation
    df_prep = df.withColumn(
        "text_profile",
        F.lower(
            F.concat_ws(
                " ",
                F.coalesce(F.col("nom_formation"), F.lit("")),
                F.coalesce(F.col("domaine"), F.lit("")),
                F.coalesce(F.col("specialite"), F.lit("")),
                F.coalesce(F.col("competences_associees"), F.lit("")),
                F.coalesce(F.col("debouches_professionnels"), F.lit("")),
            )
        ),
    ).withColumn("duree_num", F.coalesce(F.col("duree"), F.lit(3)).cast("double"))

    cat_cols = ["domaine", "type_formation", "niveau_acces", "secteur", "region"]
    stages = []
    encoded_cols = []

    for col in cat_cols:
        df_prep = df_prep.withColumn(col, F.coalesce(F.col(col), F.lit("Non renseigné")))
        idx_col = f"{col}_idx"
        ohe_col = f"{col}_ohe"
        stages.append(StringIndexer(inputCol=col, outputCol=idx_col, handleInvalid="keep"))
        stages.append(OneHotEncoder(inputCol=idx_col, outputCol=ohe_col, dropLast=False))
        encoded_cols.append(ohe_col)

    stages.append(RegexTokenizer(inputCol="text_profile", outputCol="tokens", pattern=r"[^a-zàâçéèêëîïôûùüÿñæœ0-9+]+"))
    stages.append(HashingTF(inputCol="tokens", outputCol="tf", numFeatures=64))
    stages.append(IDF(inputCol="tf", outputCol="tfidf", minDocFreq=1))

    assembler = VectorAssembler(
        inputCols=encoded_cols + ["tfidf", "duree_num"],
        outputCol="raw_features",
        handleInvalid="skip",
    )
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=False)
    stages.extend([assembler, scaler])

    pipeline = Pipeline(stages=stages)
    model = pipeline.fit(df_prep)
    featured_df = model.transform(df_prep)

    featured_df.write.mode("overwrite").parquet(str(GOLD_DIR / "ml_features"))
    print(f"[FEATURES] Built ML feature vectors for {featured_df.count()} formations -> {GOLD_DIR / 'ml_features'}")

    if own_spark:
        spark.stop()
    return featured_df


if __name__ == "__main__":
    build_ml_features()
