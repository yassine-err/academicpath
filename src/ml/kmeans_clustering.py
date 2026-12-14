"""Exploratory K-Means clustering on formations using Spark MLlib."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import GOLD_DIR, REPORTS_DIR, ensure_runtime_dirs
from src.feature_engineering.build_features import build_ml_features
from src.spark_session import get_spark_session


def run_kmeans_clustering(
    k_candidates: tuple[int, ...] = (3, 4, 5, 6, 7, 8),
    spark: SparkSession | None = None,
) -> dict:
    """Evaluate K-Means across candidate k values, pick optimal k via Silhouette, and export clusters."""
    ensure_runtime_dirs()
    own_spark = spark is None
    if spark is None:
        spark = get_spark_session("AcademicPath-KMeans")

    feat_path = GOLD_DIR / "ml_features"
    if not feat_path.exists():
        build_ml_features(spark)
    feat_df = spark.read.parquet(str(feat_path))

    evaluator = ClusteringEvaluator(
        featuresCol="features",
        predictionCol="cluster_id",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )

    eval_results: list[dict] = []
    best_model = None
    best_k = k_candidates[0]
    best_silhouette = -1.0

    for k in k_candidates:
        km = KMeans(featuresCol="features", predictionCol="cluster_id", k=k, seed=42, maxIter=30)
        model = km.fit(feat_df)
        preds = model.transform(feat_df)
        sil = float(evaluator.evaluate(preds))
        wssse = float(model.summary.trainingCost)
        eval_results.append({"k": k, "silhouette": round(sil, 4), "wssse": round(wssse, 2)})
        if sil > best_silhouette:
            best_silhouette = sil
            best_k = k
            best_model = model

    clustered_df = best_model.transform(feat_df)

    # Derive interpretable cluster labels from dominant domain + type_formation
    pdf = clustered_df.select(
        "id_formation",
        "nom_formation",
        "type_formation",
        "domaine",
        "specialite",
        "niveau_acces",
        "niveau_sortie",
        "secteur",
        "ville",
        "region",
        "etablissement",
        "cluster_id",
    ).toPandas()

    cluster_summaries = []
    label_map = {}
    for cid, grp in pdf.groupby("cluster_id"):
        top_dom = grp["domaine"].mode().iloc[0]
        top_type = grp["type_formation"].mode().iloc[0]
        top_sec = grp["secteur"].mode().iloc[0]
        label = f"Cluster {cid} : {top_dom} ({top_type})"
        label_map[int(cid)] = label
        cluster_summaries.append(
            {
                "cluster_id": int(cid),
                "cluster_label": label,
                "size": int(len(grp)),
                "dominant_domaine": top_dom,
                "dominant_type": top_type,
                "dominant_secteur": top_sec,
                "niveaux_acces": grp["niveau_acces"].value_counts().to_dict(),
            }
        )

    mapping_expr = F.create_map([F.lit(x) for kv in label_map.items() for x in kv])
    out_df = clustered_df.select(
        "id_formation",
        "nom_formation",
        "type_formation",
        "domaine",
        "niveau_acces",
        "secteur",
        "ville",
        "region",
        "etablissement",
        "cluster_id",
    ).withColumn("cluster_label", mapping_expr[F.col("cluster_id")])

    out_df.write.mode("overwrite").parquet(str(GOLD_DIR / "formations_clusters"))

    metrics_payload = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "best_k": int(best_k),
        "best_silhouette": round(best_silhouette, 4),
        "k_evaluations": eval_results,
        "clusters": sorted(cluster_summaries, key=lambda x: x["cluster_id"]),
    }
    (GOLD_DIR / "kmeans_metrics.json").write_text(
        json.dumps(metrics_payload, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (REPORTS_DIR / "kmeans_summary.json").write_text(
        json.dumps(metrics_payload, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(f"[KMEANS] Best k={best_k} (Silhouette={best_silhouette:.4f}), exported {out_df.count()} formations.")

    if own_spark:
        spark.stop()
    return metrics_payload


if __name__ == "__main__":
    run_kmeans_clustering()
