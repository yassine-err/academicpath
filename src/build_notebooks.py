"""Generate the 6 commented, executable Jupyter notebooks in notebooks/."""

from __future__ import annotations

import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS_DIR = PROJECT_ROOT / "notebooks"


def _to_source_lines(text: str) -> list[str]:
    lines = text.strip().splitlines(keepends=True)
    return lines


def _make_nb(cells: list[tuple[str, str]]) -> dict:
    nb_cells = []
    for idx, (ctype, source) in enumerate(cells):
        if ctype == "md":
            nb_cells.append(
                {
                    "cell_type": "markdown",
                    "id": f"cell-{idx:02d}",
                    "metadata": {},
                    "source": _to_source_lines(source),
                }
            )
        else:
            nb_cells.append(
                {
                    "cell_type": "code",
                    "id": f"cell-{idx:02d}",
                    "execution_count": None,
                    "metadata": {},
                    "outputs": [],
                    "source": _to_source_lines(source),
                }
            )
    return {
        "cells": nb_cells,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python", "version": "3.11"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


COMMON_SETUP = """
import os, sys
from pathlib import Path

# Configuration du chemin projet (compatible exécution locale & Databricks)
PROJECT_ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.spark_session import get_spark_session
from src.config import RAW_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, STREAMING_INCOMING_DIR, REPORTS_DIR
spark = get_spark_session("AcademicPath-Notebook")
print("Spark version:", spark.version)
"""


def build_all_notebooks() -> None:
    NOTEBOOKS_DIR.mkdir(parents=True, exist_ok=True)

    notebooks = {
        "01_data_exploration.ipynb": [
            ("md", "# 01 - Collecte et Exploration des Données Brutes (`data.gov.ma`)\nCe notebook présente l'inventaire des jeux de données téléchargés depuis `data.gov.ma` et explore leur structure brute."),
            ("code", COMMON_SETUP),
            ("code", """
import json
inv = json.loads((RAW_DIR / "sources_inventory.json").read_text(encoding="utf-8"))
for item in inv:
    print(f"[{item['id_source']}] {item['titre']} | {item['organisme']} | {item['format']} | {item['fiche_url']}")
"""),
            ("code", """
from src.ingestion.excel_reader import read_excel_any
for fname in ["universites_publiques.xlsx", "cpge_public.xlsx", "cpge_prive.xlsx", "bts_public.xlsx", "prive_menps.xlsx"]:
    sheets = read_excel_any(RAW_DIR / fname)
    sname, df = next(iter(sheets.items()))
    print(f"=== {fname} ({sname}) : {df.shape[0]} lignes, {df.shape[1]} colonnes ===")
    print("Colonnes:", list(df.columns))
    display(df.head(3)) if "display" in globals() else print(df.head(3).to_string())
"""),
        ],
        "02_data_quality.ipynb": [
            ("md", "# 02 - Qualité des Données et Pipeline Bronze → Silver\nVérification des schémas, traitement des valeurs `NULL`, normalisation des villes/régions, déduplication et audit du fichier `prive_menps.xlsx`."),
            ("code", COMMON_SETUP),
            ("code", """
from src.ingestion.bronze_ingest import ingest_raw_to_bronze
from src.preprocessing.silver_transform import run_silver_pipeline

bronze_counts = ingest_raw_to_bronze(spark)
print("Bronze counts:", bronze_counts)
quality_report = run_silver_pipeline(spark)
print("Silver etablissements:", quality_report["silver_counts"])
print("Audit prive_menps:", quality_report["prive_menps_audit"])
"""),
            ("code", """
silver_etab = spark.read.parquet(str(SILVER_DIR / "etablissement"))
silver_etab.groupBy("secteur", "est_institut_recherche").count().show()
silver_etab.select("id_etablissement", "sigle", "secteur", "ville", "region", "statut_autorisation").show(15, truncate=False)
"""),
        ],
        "03_spark_sql.ipynb": [
            ("md", "# 03 - Couche Gold et Requêtes Décisionnelles Spark SQL\nConstruction du schéma relationnel Gold (`etablissement`, `formation`, `prerequis`, `accreditation`, `passerelle`, `catalogue_unifie`) et exécution des agrégations Spark SQL."),
            ("code", COMMON_SETUP),
            ("code", """
from src.preprocessing.gold_build import run_gold_pipeline
summary = run_gold_pipeline(spark)
print("Totaux Gold:", summary["totals"])
"""),
            ("code", """
for name in ["etablissement", "formation", "prerequis", "accreditation", "passerelle"]:
    spark.read.parquet(str(GOLD_DIR / name)).createOrReplaceTempView(name)

print("--- 1. Établissements par secteur ---")
spark.sql("SELECT secteur, COUNT(*) AS nb_etablissements FROM etablissement GROUP BY secteur").show()

print("--- 2. Top villes par secteur ---")
spark.sql("SELECT ville, secteur, COUNT(*) AS nb_etablissements FROM etablissement GROUP BY ville, secteur ORDER BY nb_etablissements DESC").show(15)

print("--- 3. Formations par domaine et type ---")
spark.sql("SELECT domaine, type_formation, COUNT(*) AS nb_formations FROM formation GROUP BY domaine, type_formation ORDER BY nb_formations DESC").show(truncate=False)

print("--- 4. Répartition ville x domaine ---")
spark.sql('''
    SELECT e.ville, f.domaine, COUNT(*) AS nb_formations
    FROM formation f JOIN etablissement e ON f.id_etablissement = e.id_etablissement
    GROUP BY e.ville, f.domaine ORDER BY nb_formations DESC
''').show(15, truncate=False)

print("--- 5. Statuts d'accréditation ---")
spark.sql('''
    SELECT a.statut, COUNT(*) AS nb_formations
    FROM formation f LEFT JOIN accreditation a ON f.id_formation = a.id_formation
    GROUP BY a.statut
''').show()
"""),
        ],
        "04_structured_streaming.ipynb": [
            ("md", "# 04 - Traitement Temps Réel avec Spark Structured Streaming\nSimulation d'arrivée progressive d'événements JSON dans `streaming/incoming/`, validation par schéma explicite, routage des erreurs en quarantaine et mise à jour du catalogue Gold."),
            ("code", COMMON_SETUP),
            ("code", """
from src.streaming.simulate_events import emit_sample_batch
from src.streaming.stream_processor import process_streaming_once
from src.config import STREAMING_PROCESSED_DIR

paths = emit_sample_batch()
print("Fichiers déposés:", [p.name for p in paths])

res = process_streaming_once(spark=spark, merge_to_gold=True)
print("Résultat Structured Streaming:", res)
"""),
            ("code", """
print("--- Événements valides ---")
spark.read.parquet(str(STREAMING_PROCESSED_DIR / "valid_events")).select("event_id", "event_type", "formation_id", "source", "processed_at").show(truncate=False)

print("--- Événements en quarantaine ---")
spark.read.parquet(str(STREAMING_PROCESSED_DIR / "quarantine_events")).select("event_id", "event_type", "error_reason", "processed_at").show(truncate=False)
"""),
        ],
        "05_kmeans.ipynb": [
            ("md", "# 05 - Feature Engineering & Clustering Exploratoire K-Means (Spark MLlib)\nEncodage des caractéristiques des formations (One-Hot + TF-IDF + StandardScaler) et optimisation de K-Means via le score Silhouette."),
            ("code", COMMON_SETUP),
            ("code", """
from src.feature_engineering.build_features import build_ml_features
from src.ml.kmeans_clustering import run_kmeans_clustering

feat_df = build_ml_features(spark)
metrics = run_kmeans_clustering(k_candidates=(3, 4, 5, 6, 7, 8), spark=spark)
print(f"Meilleur k = {metrics['best_k']} | Silhouette = {metrics['best_silhouette']}")
for ev in metrics["k_evaluations"]:
    print(ev)
"""),
            ("code", """
clusters_df = spark.read.parquet(str(GOLD_DIR / "formations_clusters"))
clusters_df.groupBy("cluster_id", "cluster_label").count().orderBy("cluster_id").show(truncate=False)
"""),
        ],
        "06_recommendation_evaluation.ipynb": [
            ("md", "# 06 - Moteur de Recommandation Content-Based, Parcours & Évaluation\nCalcul de scores de compatibilité pondérés et explicables, filtrage strict des prérequis et accréditations, construction de parcours multi-étapes et évaluation sur profils synthétiques."),
            ("code", COMMON_SETUP),
            ("code", """
from src.recommendation.content_recommender import AcademicRecommender

recommender = AcademicRecommender()
demo_profile = {
    "niveau_actuel": "Bac",
    "filiere": "Sciences Mathématiques",
    "matieres_preferees": "Mathématiques, Informatique",
    "competences": "python, algorithmique, sql",
    "interets": "intelligence artificielle, big data",
    "objectif_professionnel": "Data Scientist",
    "ville_preferee": "Rabat",
    "secteur_prefere": "indifferent",
}
res = recommender.recommend(demo_profile, top_k=5)
print("Total éligibles:", res["total_eligible"], "| Exclusions:", res["excluded_counts"])
for i, r in enumerate(res["recommendations"], 1):
    print(f"#{i} [{r['score_compatibilite']}%] {r['nom_formation']} - {r['etablissement']} ({r['ville']})")
    print("   Raisons:", " | ".join(r["raisons"]))
"""),
            ("code", """
print("--- Parcours multi-étapes depuis CPGE ---")
for pw in recommender.build_pathways(start_type="CPGE", max_steps=3):
    print("*", pw["parcours_titre"])

eval_res = recommender.evaluate_on_benchmark(k=5)
print("\\n--- Évaluation sur profils synthétiques ---")
print("Precision@5:", eval_res["mean_precision_at_k"], "| Coverage (%):", eval_res["catalog_coverage_pct"], "| Taux vérifié (%):", eval_res["taux_donnees_verifiees_pct"])
"""),
        ],
    }

    for fname, cells in notebooks.items():
        nb = _make_nb(cells)
        out = NOTEBOOKS_DIR / fname
        out.write_text(json.dumps(nb, indent=2, ensure_ascii=False), encoding="utf-8")
        print("Created notebook:", out)


if __name__ == "__main__":
    build_all_notebooks()
