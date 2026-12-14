"""Spark Structured Streaming pipeline for AcademicPath.

Monitors data/streaming/incoming/ for JSON event files with an explicit
StructType schema, validates incoming events (routing malformed events to
a quarantine Parquet sink), writes valid events to processed Parquet using
checkpoints, and can merge validated catalog updates into Gold.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import (
    GOLD_DIR,
    STREAMING_CHECKPOINT_DIR,
    STREAMING_INCOMING_DIR,
    STREAMING_PROCESSED_DIR,
    ensure_runtime_dirs,
)
from src.spark_session import get_spark_session

VALID_EVENT_TYPES = [
    "etablissement_added",
    "formation_added",
    "formation_updated",
    "accreditation_updated",
    "feedback_added",
]

PAYLOAD_SCHEMA = StructType(
    [
        StructField("id_etablissement", StringType(), True),
        StructField("etablissement", StringType(), True),
        StructField("sigle_etablissement", StringType(), True),
        StructField("intitule", StringType(), True),
        StructField("type_formation", StringType(), True),
        StructField("domaine", StringType(), True),
        StructField("specialite", StringType(), True),
        StructField("niveau_acces", StringType(), True),
        StructField("niveau_sortie", StringType(), True),
        StructField("duree", IntegerType(), True),
        StructField("diplome_delivre", StringType(), True),
        StructField("ville", StringType(), True),
        StructField("region", StringType(), True),
        StructField("secteur", StringType(), True),
        StructField("statut_accreditation", StringType(), True),
        StructField("date_debut_accreditation", StringType(), True),
        StructField("date_fin_accreditation", StringType(), True),
        StructField("competences", StringType(), True),
        StructField("debouches", StringType(), True),
        StructField("filiere_requise", StringType(), True),
        StructField("id_profil", StringType(), True),
        StructField("type_feedback", StringType(), True),
        StructField("source_url", StringType(), True),
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("formation_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("source", StringType(), True),
        StructField("payload", PAYLOAD_SCHEMA, True),
    ]
)


def _route_microbatch(batch_df: DataFrame, batch_id: int) -> None:
    """Validate each micro-batch and split into valid_events vs quarantine_events."""
    if batch_df.isEmpty():
        return

    tagged = batch_df.withColumn("processed_at", F.lit(datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")))
    tagged = tagged.withColumn("batch_id", F.lit(batch_id))

    valid_cond = (
        F.col("event_id").isNotNull()
        & (F.trim(F.col("event_id")) != "")
        & F.col("event_type").isin(VALID_EVENT_TYPES)
        & F.col("timestamp").isNotNull()
        & F.col("payload").isNotNull()
    )

    valid_df = tagged.filter(valid_cond)
    invalid_df = tagged.filter(~valid_cond).withColumn(
        "error_reason",
        F.when(F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""), F.lit("Missing event_id"))
        .when(~F.col("event_type").isin(VALID_EVENT_TYPES), F.lit("Unsupported event_type"))
        .when(F.col("payload").isNull(), F.lit("Missing payload"))
        .otherwise(F.lit("Schema validation error")),
    )

    if not valid_df.isEmpty():
        valid_df.write.mode("append").parquet(str(STREAMING_PROCESSED_DIR / "valid_events"))
    if not invalid_df.isEmpty():
        invalid_df.write.mode("append").parquet(str(STREAMING_PROCESSED_DIR / "quarantine_events"))


def process_streaming_once(spark: SparkSession | None = None, merge_to_gold: bool = True) -> dict:
    """Run Spark Structured Streaming with availableNow=True to process pending incoming JSON files."""
    ensure_runtime_dirs()
    own_spark = spark is None
    if spark is None:
        spark = get_spark_session("AcademicPath-Streaming")

    stream_df = (
        spark.readStream.schema(EVENT_SCHEMA)
        .option("maxFilesPerTrigger", 10)
        .json(str(STREAMING_INCOMING_DIR))
    )

    query = (
        stream_df.writeStream.foreachBatch(_route_microbatch)
        .option("checkpointLocation", str(STREAMING_CHECKPOINT_DIR / "events_router"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    valid_path = STREAMING_PROCESSED_DIR / "valid_events"
    quarantine_path = STREAMING_PROCESSED_DIR / "quarantine_events"

    valid_count = spark.read.parquet(str(valid_path)).count() if valid_path.exists() else 0
    quarantine_count = spark.read.parquet(str(quarantine_path)).count() if quarantine_path.exists() else 0

    merged_count = 0
    if merge_to_gold and valid_path.exists():
        merged_count = apply_valid_events_to_gold(spark)

    summary = {
        "valid_events_total": valid_count,
        "quarantine_events_total": quarantine_count,
        "merged_formations_in_gold": merged_count,
        "checked_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    if own_spark:
        spark.stop()
    return summary


def apply_valid_events_to_gold(spark: SparkSession) -> int:
    """Apply validated formation_added / accreditation_updated events into Gold catalogue_unifie."""
    valid_path = STREAMING_PROCESSED_DIR / "valid_events"
    cat_path = GOLD_DIR / "catalogue_unifie"
    if not valid_path.exists() or not cat_path.exists():
        return 0

    events_df = spark.read.parquet(str(valid_path))
    add_events = events_df.filter(F.col("event_type") == "formation_added").collect()
    upd_events = events_df.filter(F.col("event_type") == "accreditation_updated").collect()

    if not add_events and not upd_events:
        return 0

    cat_df = spark.read.parquet(str(cat_path))
    existing_ids = {r["id_formation"] for r in cat_df.select("id_formation").collect()}

    new_rows = []
    for ev in add_events:
        fid = ev["formation_id"]
        if not fid or fid in existing_ids:
            continue
        p = ev["payload"]
        new_rows.append(
            {
                "id_formation": fid,
                "id_etablissement": p["id_etablissement"] or "ETAB-STREAM",
                "nom_formation": p["intitule"] or "Formation Stream",
                "type_formation": p["type_formation"] or "Cycle Ingénieur",
                "domaine": p["domaine"] or "Informatique, IA & Data",
                "specialite": p["specialite"] or "Big Data & IA",
                "niveau_acces": p["niveau_acces"] or "Bac+2",
                "niveau_sortie": p["niveau_sortie"] or "Bac+5",
                "duree": int(p["duree"] or 3),
                "diplome_delivre": p["diplome_delivre"] or "Diplôme Accrédité",
                "competences_associees": p["competences"] or "spark, python, machine learning, big data",
                "debouches_professionnels": p["debouches"] or "Data Engineer, Data Scientist",
                "frais_annuels_mad": None,
                "diplome_requis": p["niveau_acces"] or "Bac+2",
                "filiere_requise": p["filiere_requise"] or "Sciences Mathématiques;Informatique",
                "matieres_requises": "Mathématiques, Informatique",
                "niveau_minimum": "Sélection sur dossier",
                "concours": "Étude de dossier",
                "etablissement": p["etablissement"] or "Établissement Stream",
                "sigle_etablissement": p["sigle_etablissement"] or (p["etablissement"] or "STREAM")[:20],
                "universite": p["etablissement"] or "Flux Temps Réel",
                "ville": p["ville"] or "Rabat",
                "region": p["region"] or "Rabat-Salé-Kénitra",
                "secteur": p["secteur"] or "public",
                "statut_autorisation": "autorise" if (p["secteur"] == "prive") else "public",
                "statut_accreditation": p["statut_accreditation"] or "valide",
                "date_debut_accreditation": p["date_debut_accreditation"] or "2025-09-01",
                "date_fin_accreditation": p["date_fin_accreditation"] or "2029-08-31",
                "source_id": ev["source"] or "STREAMING",
                "source_url": p["source_url"] or "https://data.gov.ma/",
                "date_consultation": (ev["timestamp"] or "")[:10],
            }
        )
        existing_ids.add(fid)

    if new_rows:
        add_df = spark.createDataFrame(new_rows, schema=cat_df.schema)
        cat_df = cat_df.unionByName(add_df)

    # Apply accreditation updates if any
    if upd_events:
        upd_map = {ev["formation_id"]: ev["payload"]["statut_accreditation"] for ev in upd_events if ev["formation_id"] and ev["payload"]["statut_accreditation"]}
        for fid, new_stat in upd_map.items():
            cat_df = cat_df.withColumn(
                "statut_accreditation",
                F.when(F.col("id_formation") == fid, F.lit(new_stat)).otherwise(F.col("statut_accreditation")),
            )

    if new_rows or upd_events:
        # Write via temp path then replace to avoid Spark self-overwrite issues
        tmp_out = GOLD_DIR / "_catalogue_unifie_tmp"
        cat_df.write.mode("overwrite").parquet(str(tmp_out))
        spark.read.parquet(str(tmp_out)).write.mode("overwrite").parquet(str(cat_path))

    return len(new_rows)


if __name__ == "__main__":
    res = process_streaming_once()
    print(json.dumps(res, indent=2))
