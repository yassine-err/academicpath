"""Backend service layer integrating Gold Parquet tables, Spark SQL, Structured Streaming, and ML recommender."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import GOLD_DIR, RAW_DIR, REPORTS_DIR, STREAMING_PROCESSED_DIR
from src.recommendation.content_recommender import AcademicRecommender
from src.streaming.simulate_events import emit_event
from src.streaming.stream_processor import process_streaming_once


class AcademicDataService:
    """Thread-safe facade over Gold Parquet analytics and recommender artifacts."""

    def __init__(self) -> None:
        self.recommender = AcademicRecommender()
        self.etablissements_df = pd.read_parquet(GOLD_DIR / "etablissement")
        self.sources_df = pd.read_parquet(GOLD_DIR / "source_donnee")

    def reload(self) -> None:
        self.recommender.reload()
        self.etablissements_df = pd.read_parquet(GOLD_DIR / "etablissement")
        self.sources_df = pd.read_parquet(GOLD_DIR / "source_donnee")

    def search_formations(
        self,
        q: str | None = None,
        secteur: str | None = None,
        ville: str | None = None,
        region: str | None = None,
        domaine: str | None = None,
        niveau_acces: str | None = None,
        type_formation: str | None = None,
        only_valid: bool = True,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, Any]:
        df = self.recommender.catalogue_df.copy()
        if only_valid:
            df = df[df["statut_accreditation"] == "valide"]
        if secteur and secteur != "tous":
            df = df[df["secteur"].str.lower() == secteur.lower()]
        if ville and ville != "toutes":
            df = df[df["ville"].str.lower() == ville.lower()]
        if region and region != "toutes":
            df = df[df["region"].str.lower() == region.lower()]
        if domaine and domaine != "tous":
            df = df[df["domaine"].str.lower() == domaine.lower()]
        if niveau_acces and niveau_acces != "tous":
            df = df[df["niveau_acces"].str.lower() == niveau_acces.lower()]
        if type_formation and type_formation != "tous":
            df = df[df["type_formation"].str.lower() == type_formation.lower()]
        if q:
            ql = q.strip().lower()
            mask = (
                df["nom_formation"].fillna("").str.lower().str.contains(ql, regex=False)
                | df["etablissement"].fillna("").str.lower().str.contains(ql, regex=False)
                | df["specialite"].fillna("").str.lower().str.contains(ql, regex=False)
                | df["ville"].fillna("").str.lower().str.contains(ql, regex=False)
                | df["competences_associees"].fillna("").str.lower().str.contains(ql, regex=False)
            )
            df = df[mask]

        total = int(len(df))
        page = df.iloc[offset : offset + limit].copy()
        records = json.loads(page.to_json(orient="records", force_ascii=False))
        return {"total": total, "items": records}

    def get_filter_options(self) -> dict[str, list[str]]:
        df = self.recommender.catalogue_df
        return {
            "secteurs": sorted(df["secteur"].dropna().unique().tolist()),
            "villes": sorted(df["ville"].dropna().unique().tolist()),
            "regions": sorted(df["region"].dropna().unique().tolist()),
            "domaines": sorted(df["domaine"].dropna().unique().tolist()),
            "niveaux_acces": sorted(df["niveau_acces"].dropna().unique().tolist()),
            "types_formation": sorted(df["type_formation"].dropna().unique().tolist()),
        }

    def get_dashboard_summary(self) -> dict[str, Any]:
        analytics_path = GOLD_DIR / "analytics_summary.json"
        analytics = json.loads(analytics_path.read_text(encoding="utf-8")) if analytics_path.exists() else {}

        # Refresh live totals from current catalogue (reflecting streaming updates)
        cat = self.recommender.catalogue_df
        etab = self.etablissements_df

        analytics["live_totals"] = {
            "etablissements": int(len(etab)),
            "etablissements_public": int((etab["secteur"] == "public").sum()),
            "etablissements_prive": int((etab["secteur"] == "prive").sum()),
            "instituts_recherche": int(etab["est_institut_recherche"].sum()),
            "formations": int(len(cat)),
            "formations_valides": int((cat["statut_accreditation"] == "valide").sum()),
            "passerelles": int(len(self.recommender.passerelle_df)),
            "sources": int(len(self.sources_df)),
        }

        # Live aggregations over current Gold catalogue
        analytics["live_par_domaine"] = (
            cat.groupby("domaine").size().reset_index(name="nb_formations").sort_values("nb_formations", ascending=False).to_dict(orient="records")
        )
        analytics["live_par_secteur_formations"] = (
            cat.groupby("secteur").size().reset_index(name="nb_formations").to_dict(orient="records")
        )
        analytics["live_par_region_etablissements"] = (
            etab.groupby(["region", "secteur"]).size().reset_index(name="nb_etablissements").to_dict(orient="records")
        )
        analytics["live_top_villes"] = (
            etab.groupby("ville").size().reset_index(name="nb_etablissements").sort_values("nb_etablissements", ascending=False).head(12).to_dict(orient="records")
        )

        kmeans_path = GOLD_DIR / "kmeans_metrics.json"
        analytics["kmeans"] = json.loads(kmeans_path.read_text(encoding="utf-8")) if kmeans_path.exists() else {}

        dq_path = REPORTS_DIR / "data_quality_report.json"
        analytics["data_quality"] = json.loads(dq_path.read_text(encoding="utf-8")) if dq_path.exists() else {}

        eval_path = REPORTS_DIR / "recommendation_evaluation.json"
        analytics["evaluation"] = json.loads(eval_path.read_text(encoding="utf-8")) if eval_path.exists() else {}

        inv_path = RAW_DIR / "sources_inventory.json"
        analytics["sources_inventory"] = json.loads(inv_path.read_text(encoding="utf-8")) if inv_path.exists() else []

        # Streaming status
        valid_p = STREAMING_PROCESSED_DIR / "valid_events"
        quar_p = STREAMING_PROCESSED_DIR / "quarantine_events"
        valid_events = pd.read_parquet(valid_p) if valid_p.exists() else pd.DataFrame()
        quar_events = pd.read_parquet(quar_p) if quar_p.exists() else pd.DataFrame()

        analytics["streaming"] = {
            "valid_count": int(len(valid_events)),
            "quarantine_count": int(len(quar_events)),
            "recent_valid": json.loads(
                valid_events[["event_id", "event_type", "formation_id", "timestamp", "source", "processed_at"]]
                .tail(10)
                .to_json(orient="records", force_ascii=False)
            )
            if not valid_events.empty
            else [],
            "recent_quarantine": json.loads(
                quar_events[["event_id", "event_type", "error_reason", "processed_at"]]
                .tail(10)
                .to_json(orient="records", force_ascii=False)
            )
            if not quar_events.empty
            else [],
        }

        return analytics

    def trigger_live_stream_event(self, event_payload: dict[str, Any]) -> dict[str, Any]:
        """Emit a JSON event to streaming/incoming/ and process it via Spark Structured Streaming."""
        emitted_path = emit_event(event_payload)
        stream_summary = process_streaming_once(merge_to_gold=True)
        self.reload()
        return {
            "emitted_file": emitted_path.name,
            "stream_summary": stream_summary,
        }


_service_instance: AcademicDataService | None = None


def get_data_service() -> AcademicDataService:
    global _service_instance
    if _service_instance is None:
        _service_instance = AcademicDataService()
    return _service_instance
