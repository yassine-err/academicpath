# Databricks notebook source
# MAGIC %md
# MAGIC # AcademicPath sur Databricks
# MAGIC Exécution complète du pipeline sur Databricks Free Edition (calcul serverless) :
# MAGIC Bronze → Silver → Gold → Structured Streaming → MLlib K-Means → Recommandation.
# MAGIC
# MAGIC **Avant de lancer :** placer ce notebook à la racine du dossier `AcademicPath` (à côté de `src/`)
# MAGIC et créer le volume `workspace.default.academicpath` (Catalog → workspace → default → Create → Volume).

# COMMAND ----------

# MAGIC %pip install xlrd openpyxl

# COMMAND ----------

import os, sys

# Les couches Parquet, le streaming et la base vont dans le volume Unity Catalog
os.environ["ACADEMICPATH_DATA_DIR"] = "/Volumes/workspace/default/academicpath"

# Racine du projet = dossier qui contient ce notebook
PROJECT_ROOT = os.path.dirname(dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get())
PROJECT_ROOT = "/Workspace" + PROJECT_ROOT if not PROJECT_ROOT.startswith("/Workspace") else PROJECT_ROOT
sys.path.insert(0, PROJECT_ROOT)
print("Projet :", PROJECT_ROOT)
print("Données :", os.environ["ACADEMICPATH_DATA_DIR"])
print("Spark :", spark.version)

# COMMAND ----------

# MAGIC %md ## 1. Bronze et Silver

# COMMAND ----------

from src.ingestion.bronze_ingest import ingest_raw_to_bronze
from src.preprocessing.silver_transform import run_silver_pipeline

print("Bronze :", ingest_raw_to_bronze(spark))
quality = run_silver_pipeline(spark)
print("Silver :", quality["silver_counts"])

# COMMAND ----------

# MAGIC %md ## 2. Gold et Spark SQL

# COMMAND ----------

from src.preprocessing.gold_build import run_gold_pipeline
from src.config import GOLD_DIR

print("Gold :", run_gold_pipeline(spark)["totals"])
for name in ["etablissement", "formation", "accreditation", "passerelle"]:
    spark.read.parquet(str(GOLD_DIR / name)).createOrReplaceTempView(name)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT e.region, e.secteur, COUNT(*) AS nb_etablissements
# MAGIC FROM etablissement e
# MAGIC GROUP BY e.region, e.secteur
# MAGIC ORDER BY nb_etablissements DESC

# COMMAND ----------

# MAGIC %md ## 3. Structured Streaming (trigger availableNow, compatible serverless)

# COMMAND ----------

from src.streaming.simulate_events import emit_sample_batch
from src.streaming.stream_processor import process_streaming_once
from src.config import STREAMING_PROCESSED_DIR

print("Fichiers déposés :", [p.name for p in emit_sample_batch()])
print(process_streaming_once(spark=spark, merge_to_gold=True))
display(spark.read.parquet(str(STREAMING_PROCESSED_DIR / "valid_events")))
display(spark.read.parquet(str(STREAMING_PROCESSED_DIR / "quarantine_events")))

# COMMAND ----------

# MAGIC %md ## 4. Spark MLlib : K-Means

# COMMAND ----------

from src.feature_engineering.build_features import build_ml_features
from src.ml.kmeans_clustering import run_kmeans_clustering

build_ml_features(spark)
metrics = run_kmeans_clustering(k_candidates=(3, 4, 5, 6, 7, 8), spark=spark)
print(f"Meilleur k = {metrics['best_k']} | Silhouette = {metrics['best_silhouette']}")
display(spark.createDataFrame(metrics["k_evaluations"]))

# COMMAND ----------

# MAGIC %md ## 5. Recommandation et évaluation

# COMMAND ----------

from src.recommendation.content_recommender import AcademicRecommender

reco = AcademicRecommender()
profil = {
    "niveau_actuel": "Bac", "filiere": "Sciences Mathématiques",
    "matieres_preferees": "Mathématiques, Informatique", "competences": "python, algorithmique, sql",
    "interets": "intelligence artificielle, big data", "objectif_professionnel": "Data Scientist",
    "ville_preferee": "Rabat", "secteur_prefere": "indifferent",
}
res = reco.recommend(profil, top_k=5)
print("Éligibles :", res["total_eligible"], "| Exclusions :", res["excluded_counts"])
for i, r in enumerate(res["recommendations"], 1):
    print(f"#{i} [{r['score_compatibilite']}%] {r['nom_formation']} - {r['etablissement']} ({r['ville']})")
print("Precision@5 :", reco.evaluate_on_benchmark(k=5)["mean_precision_at_k"])

# COMMAND ----------

# MAGIC %md ## 6. Tables Unity Catalog pour un tableau de bord Databricks

# COMMAND ----------

for name in ["catalogue_unifie", "etablissement", "formations_clusters"]:
    (spark.read.parquet(str(GOLD_DIR / name))
          .write.mode("overwrite").option("overwriteSchema", "true")
          .saveAsTable(f"workspace.default.ap_{name}"))
print("Tables créées : workspace.default.ap_catalogue_unifie, ap_etablissement, ap_formations_clusters")
