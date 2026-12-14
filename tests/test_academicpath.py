"""Comprehensive pytest suite for AcademicPath (Section 12 validation checklist)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest
from fastapi.testclient import TestClient

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from backend.app import app
from database import db
from src.config import BRONZE_DIR, GOLD_DIR, RAW_DIR, SILVER_DIR, STREAMING_PROCESSED_DIR
from src.ingestion.excel_reader import read_excel_any
from src.preprocessing.silver_transform import _clean_text, _normalize_city
from src.recommendation.content_recommender import AcademicRecommender


def test_raw_files_exist_and_readable():
    expected = [
        "universites_publiques.xlsx",
        "cpge_public.xlsx",
        "cpge_prive.xlsx",
        "bts_public.xlsx",
        "prive_menps.xlsx",
        "sources_inventory.json",
    ]
    for fname in expected:
        assert (RAW_DIR / fname).exists(), f"Missing raw file: {fname}"

    sheets = read_excel_any(RAW_DIR / "universites_publiques.xlsx")
    df = next(iter(sheets.values()))
    assert len(df) == 165
    assert "Etablissement" in df.columns
    assert "Ville" in df.columns


def test_silver_cleaning_and_deduplication():
    assert _clean_text("\ufeffAgadir ") == "Agadir"
    assert _clean_text("NULL") is None
    assert _normalize_city("FEG Guelmim") == "Guelmim"
    assert _normalize_city("Agadir (Mun.)") == "Agadir"
    assert _normalize_city("Anfa (Arrond.)", "Préf. d’Arr. Casablanca A") == "Casablanca"

    etab_df = pd.read_parquet(SILVER_DIR / "etablissement")
    assert len(etab_df) > 300
    assert etab_df["ville"].isna().sum() == 0
    assert etab_df["region"].isna().sum() == 0
    # Verify 3 scientific research institutes are flagged
    assert int(etab_df["est_institut_recherche"].sum()) == 3
    # Verify both public and private sectors exist
    assert set(etab_df["secteur"].unique()) == {"public", "prive"}


def test_gold_joins_and_accreditations():
    etab_df = pd.read_parquet(GOLD_DIR / "etablissement")
    form_df = pd.read_parquet(GOLD_DIR / "formation")
    accred_df = pd.read_parquet(GOLD_DIR / "accreditation")
    cat_df = pd.read_parquet(GOLD_DIR / "catalogue_unifie")

    # Every formation must map to an existing establishment
    assert set(form_df["id_etablissement"]).issubset(set(etab_df["id_etablissement"]))
    assert len(accred_df) == len(form_df)
    assert len(cat_df) >= len(form_df)
    # Fees must not be fabricated
    assert cat_df["frais_annuels_mad"].isna().all()


def test_accreditation_filter_in_recommender():
    rec = AcademicRecommender()
    # Inject a temporary expired formation in memory to verify filtering
    expired_row = rec.catalogue_df.iloc[0].copy()
    expired_row["id_formation"] = "FORM-EXPIRED-TEST"
    expired_row["statut_accreditation"] = "expiree"
    rec.catalogue_df = pd.concat([rec.catalogue_df, pd.DataFrame([expired_row])], ignore_index=True)

    res = rec.recommend(
        {
            "niveau_actuel": expired_row["niveau_acces"],
            "filiere": "Sciences Mathématiques",
            "competences": "python, spark",
            "interets": "ia, data",
        },
        top_k=50,
        include_non_verified=False,
    )
    returned_ids = {r["id_formation"] for r in res["recommendations"]}
    assert "FORM-EXPIRED-TEST" not in returned_ids
    assert res["excluded_counts"]["accreditation_invalide"] >= 1


def test_streaming_and_kmeans_outputs():
    valid_df = pd.read_parquet(STREAMING_PROCESSED_DIR / "valid_events")
    quar_df = pd.read_parquet(STREAMING_PROCESSED_DIR / "quarantine_events")
    assert len(valid_df) >= 3
    assert len(quar_df) >= 1

    km_metrics = json.loads((GOLD_DIR / "kmeans_metrics.json").read_text(encoding="utf-8"))
    assert km_metrics["best_k"] >= 3
    assert km_metrics["best_silhouette"] > 0.2


def test_api_end_to_end():
    db.init_db()
    with TestClient(app) as client:
        # Health
        r = client.get("/api/health")
        assert r.status_code == 200
        assert r.json()["status"] == "ok"

        # Invalid profile 404
        r404 = client.get("/api/profile/UNKNOWN-999")
        assert r404.status_code == 404

        # Invalid recommendation payload 422
        r422 = client.post("/api/recommendations", json={"top_k": 5})
        assert r422.status_code == 422

        # End-to-end: create profile -> recommend -> pathway -> feedback -> favorite
        prof_resp = client.post(
            "/api/profile",
            json={
                "nom_complet": "Test Pytest Étudiant",
                "niveau_actuel": "Bac",
                "filiere": "Sciences Mathématiques",
                "competences": "python, algorithmique, mathématiques",
                "interets": "intelligence artificielle, big data",
                "objectif_professionnel": "Data Scientist",
                "ville_preferee": "Rabat",
                "secteur_prefere": "indifferent",
                "est_demonstration": True,
                "consentement_rgpd": True,
            },
        )
        assert prof_resp.status_code == 200
        pid = prof_resp.json()["id_profil"]

        rec_resp = client.post("/api/recommendations", json={"id_profil": pid, "top_k": 5})
        assert rec_resp.status_code == 200
        recs = rec_resp.json()["recommendations"]
        assert len(recs) > 0
        first_fid = recs[0]["id_formation"]
        assert "score_compatibilite" in recs[0]
        assert len(recs[0]["raisons"]) > 0

        pw_resp = client.post("/api/pathways", json={"type_formation": "CPGE", "max_steps": 3})
        assert pw_resp.status_code == 200
        assert len(pw_resp.json()["pathways"]) >= 1

        fb_resp = client.post(
            "/api/feedback",
            json={"id_profil": pid, "id_formation": first_fid, "type_feedback": "pertinente"},
        )
        assert fb_resp.status_code == 200

        fav_resp = client.post("/api/favorites/toggle", json={"id_profil": pid, "id_formation": first_fid})
        assert fav_resp.status_code == 200
        assert fav_resp.json()["status"] in {"added", "removed"}

        dash_resp = client.get("/api/dashboard/summary")
        assert dash_resp.status_code == 200
        assert dash_resp.json()["live_totals"]["formations"] >= 700
