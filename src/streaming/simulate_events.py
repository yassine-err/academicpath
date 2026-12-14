"""Simulated real-time event generator for Spark Structured Streaming."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import STREAMING_INCOMING_DIR, ensure_runtime_dirs

SAMPLE_EVENTS = [
    {
        "event_id": "evt-0001",
        "event_type": "formation_added",
        "formation_id": "FORM-STR-001",
        "timestamp": "2026-12-05T10:00:00Z",
        "source": "catalogue_admin",
        "payload": {
            "id_etablissement": "ETAB-0009",
            "etablissement": "Ecole Nationale Supérieure d'Informatique et d'Analyse des Systèmes Rabat",
            "sigle_etablissement": "ENSIAS Rabat",
            "intitule": "Cycle Ingénieur - Intelligence Artificielle & Big Data Décisionnel (Flux)",
            "type_formation": "Cycle Ingénieur",
            "domaine": "Informatique, IA & Data",
            "specialite": "Big Data Analytics, Spark & IA Générative",
            "niveau_acces": "Bac+2",
            "niveau_sortie": "Bac+5",
            "duree": 3,
            "diplome_delivre": "Diplôme d'Ingénieur d'État",
            "ville": "Rabat",
            "region": "Rabat-Salé-Kénitra",
            "secteur": "public",
            "statut_accreditation": "valide",
            "date_debut_accreditation": "2025-09-01",
            "date_fin_accreditation": "2029-08-31",
            "competences": "apache spark, python, machine learning, data engineering, sql",
            "debouches": "Data Engineer, Lead Data Scientist, Architecte Big Data",
            "filiere_requise": "MP;PSI;SMI;MIP",
            "source_url": "https://ensias.um5.ac.ma/",
        },
    },
    {
        "event_id": "evt-0002",
        "event_type": "formation_added",
        "formation_id": "FORM-STR-002",
        "timestamp": "2026-12-05T10:05:00Z",
        "source": "catalogue_admin",
        "payload": {
            "id_etablissement": "ETAB-PRIV-002",
            "etablissement": "Université Mohammed VI Polytechnique",
            "sigle_etablissement": "UM6P",
            "intitule": "Master Spécialisé Data Science & Business Analytics (Flux)",
            "type_formation": "Master",
            "domaine": "Informatique, IA & Data",
            "specialite": "Science des Données et Décision",
            "niveau_acces": "Bac+3",
            "niveau_sortie": "Bac+5",
            "duree": 2,
            "diplome_delivre": "Master Spécialisé Reconnu par l'État",
            "ville": "Ben Guerir",
            "region": "Marrakech-Safi",
            "secteur": "prive",
            "statut_accreditation": "valide",
            "date_debut_accreditation": "2025-09-01",
            "date_fin_accreditation": "2029-08-31",
            "competences": "python, machine learning, deep learning, spark, statistiques",
            "debouches": "Data Scientist, Consultant IA",
            "filiere_requise": "Informatique;Mathématiques;Économie",
            "source_url": "https://www.um6p.ma/",
        },
    },
    {
        "event_id": "evt-0003",
        "event_type": "accreditation_updated",
        "formation_id": "FORM-STR-002",
        "timestamp": "2026-12-05T10:10:00Z",
        "source": "audit_accreditation",
        "payload": {
            "statut_accreditation": "valide",
            "date_debut_accreditation": "2025-09-01",
            "date_fin_accreditation": "2030-08-31",
        },
    },
    {
        "event_id": "evt-0004-invalid",
        "event_type": "unknown_event_type",
        "formation_id": "FORM-BAD",
        "timestamp": "2026-12-05T10:12:00Z",
        "source": "test_quarantine",
        "payload": {"intitule": "Événement volontairement invalide pour tester la quarantaine"},
    },
]


def emit_event(event: dict, filename: str | None = None) -> Path:
    """Write a single JSON event file into data/streaming/incoming/."""
    ensure_runtime_dirs()
    if filename is None:
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
        filename = f"{event.get('event_id', 'evt')}_{ts}.json"
    out_path = STREAMING_INCOMING_DIR / filename
    out_path.write_text(json.dumps(event, ensure_ascii=False), encoding="utf-8")
    return out_path


def emit_sample_batch() -> list[Path]:
    """Emit all sample events progressively as separate JSON files."""
    paths = []
    for idx, ev in enumerate(SAMPLE_EVENTS, start=1):
        paths.append(emit_event(ev, filename=f"batch_event_{idx:02d}_{ev['event_id']}.json"))
    return paths


if __name__ == "__main__":
    written = emit_sample_batch()
    for p in written:
        print("Emitted:", p)
