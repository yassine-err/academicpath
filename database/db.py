"""SQLite application database for student profiles, favorites, and feedback.

Designed with clean SQL queries so migration to MySQL (via SQLAlchemy/PyMySQL)
is straightforward when a MySQL server is provisioned.
"""

from __future__ import annotations

import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.config import DB_PATH, ensure_runtime_dirs

DEMO_PROFILES = [
    {
        "id_profil": "DEMO-BAC-IA",
        "nom_complet": "Salma Bennani (Profil Démo)",
        "niveau_actuel": "Bac",
        "filiere": "Sciences Mathématiques",
        "moyenne_generale": 16.4,
        "matieres_preferees": "Mathématiques, Informatique, Physique",
        "competences": "python, algorithmique, mathématiques, logique",
        "interets": "intelligence artificielle, big data, génie logiciel",
        "ville_preferee": "Rabat",
        "region_preferee": "Rabat-Salé-Kénitra",
        "secteur_prefere": "indifferent",
        "objectif_professionnel": "Devenir Ingénieure Data & Intelligence Artificielle",
        "est_demonstration": 1,
        "consentement_rgpd": 1,
    },
    {
        "id_profil": "DEMO-BAC2-DATA",
        "nom_complet": "Youssef El Amrani (Profil Démo)",
        "niveau_actuel": "Bac+2",
        "filiere": "DUT Génie Informatique",
        "moyenne_generale": 15.2,
        "matieres_preferees": "Bases de données, Développement Web, Statistiques",
        "competences": "spark, sql, python, java, machine learning",
        "interets": "big data, cloud, systèmes distribués, ia",
        "ville_preferee": "Casablanca",
        "region_preferee": "Casablanca-Settat",
        "secteur_prefere": "indifferent",
        "objectif_professionnel": "Devenir Data Engineer / Ingénieur Big Data",
        "est_demonstration": 1,
        "consentement_rgpd": 1,
    },
    {
        "id_profil": "DEMO-BAC-ECO",
        "nom_complet": "Kenza Tazi (Profil Démo)",
        "niveau_actuel": "Bac",
        "filiere": "Sciences Économiques",
        "moyenne_generale": 14.8,
        "matieres_preferees": "Économie, Comptabilité, Mathématiques",
        "competences": "comptabilité, finance, gestion, Excel",
        "interets": "audit, finance d'entreprise, business analytics",
        "ville_preferee": "Casablanca",
        "region_preferee": "Casablanca-Settat",
        "secteur_prefere": "public",
        "objectif_professionnel": "Analyste financier ou Auditeur en cabinet",
        "est_demonstration": 1,
        "consentement_rgpd": 1,
    },
]


def _get_conn(db_path: Path | None = None) -> sqlite3.Connection:
    ensure_runtime_dirs()
    path = db_path or DB_PATH
    conn = sqlite3.connect(str(path), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(db_path: Path | None = None) -> None:
    """Create application tables and seed demo profiles if empty."""
    conn = _get_conn(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS profil_etudiant (
                id_profil TEXT PRIMARY KEY,
                nom_complet TEXT,
                niveau_actuel TEXT NOT NULL,
                filiere TEXT NOT NULL,
                moyenne_generale REAL,
                matieres_preferees TEXT,
                competences TEXT,
                interets TEXT,
                ville_preferee TEXT,
                region_preferee TEXT,
                secteur_prefere TEXT DEFAULT 'indifferent',
                objectif_professionnel TEXT,
                est_demonstration INTEGER DEFAULT 0,
                consentement_rgpd INTEGER DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS feedback (
                id_feedback INTEGER PRIMARY KEY AUTOINCREMENT,
                id_profil TEXT NOT NULL,
                id_formation TEXT NOT NULL,
                type_feedback TEXT NOT NULL,
                commentaire TEXT,
                date_feedback TEXT NOT NULL,
                FOREIGN KEY (id_profil) REFERENCES profil_etudiant(id_profil)
            );

            CREATE TABLE IF NOT EXISTS favoris (
                id_favori INTEGER PRIMARY KEY AUTOINCREMENT,
                id_profil TEXT NOT NULL,
                id_formation TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE(id_profil, id_formation),
                FOREIGN KEY (id_profil) REFERENCES profil_etudiant(id_profil)
            );
            """
        )

        count = conn.execute("SELECT COUNT(*) FROM profil_etudiant").fetchone()[0]
        if count == 0:
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            for p in DEMO_PROFILES:
                conn.execute(
                    """
                    INSERT INTO profil_etudiant (
                        id_profil, nom_complet, niveau_actuel, filiere, moyenne_generale,
                        matieres_preferees, competences, interets, ville_preferee,
                        region_preferee, secteur_prefere, objectif_professionnel,
                        est_demonstration, consentement_rgpd, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        p["id_profil"],
                        p["nom_complet"],
                        p["niveau_actuel"],
                        p["filiere"],
                        p["moyenne_generale"],
                        p["matieres_preferees"],
                        p["competences"],
                        p["interets"],
                        p["ville_preferee"],
                        p["region_preferee"],
                        p["secteur_prefere"],
                        p["objectif_professionnel"],
                        p["est_demonstration"],
                        p["consentement_rgpd"],
                        now,
                        now,
                    ),
                )
        conn.commit()
    finally:
        conn.close()


def list_profiles(db_path: Path | None = None) -> list[dict[str, Any]]:
    conn = _get_conn(db_path)
    try:
        rows = conn.execute("SELECT * FROM profil_etudiant ORDER BY est_demonstration DESC, updated_at DESC").fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def get_profile(id_profil: str, db_path: Path | None = None) -> dict[str, Any] | None:
    conn = _get_conn(db_path)
    try:
        row = conn.execute("SELECT * FROM profil_etudiant WHERE id_profil = ?", (id_profil,)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def upsert_profile(data: dict[str, Any], db_path: Path | None = None) -> dict[str, Any]:
    conn = _get_conn(db_path)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    id_profil = data.get("id_profil") or f"PROF-{uuid.uuid4().hex[:8].upper()}"
    try:
        existing = conn.execute("SELECT created_at FROM profil_etudiant WHERE id_profil = ?", (id_profil,)).fetchone()
        created_at = existing["created_at"] if existing else now
        conn.execute(
            """
            INSERT OR REPLACE INTO profil_etudiant (
                id_profil, nom_complet, niveau_actuel, filiere, moyenne_generale,
                matieres_preferees, competences, interets, ville_preferee,
                region_preferee, secteur_prefere, objectif_professionnel,
                est_demonstration, consentement_rgpd, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                id_profil,
                data.get("nom_complet"),
                data["niveau_actuel"],
                data["filiere"],
                data.get("moyenne_generale"),
                data.get("matieres_preferees", ""),
                data.get("competences", ""),
                data.get("interets", ""),
                data.get("ville_preferee"),
                data.get("region_preferee"),
                data.get("secteur_prefere", "indifferent"),
                data.get("objectif_professionnel", ""),
                int(bool(data.get("est_demonstration", False))),
                int(bool(data.get("consentement_rgpd", True))),
                created_at,
                now,
            ),
        )
        conn.commit()
        return get_profile(id_profil, db_path) or {}
    finally:
        conn.close()


def add_feedback(data: dict[str, Any], db_path: Path | None = None) -> dict[str, Any]:
    conn = _get_conn(db_path)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        cur = conn.execute(
            """
            INSERT INTO feedback (id_profil, id_formation, type_feedback, commentaire, date_feedback)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                data["id_profil"],
                data["id_formation"],
                data["type_feedback"],
                data.get("commentaire"),
                now,
            ),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM feedback WHERE id_feedback = ?", (cur.lastrowid,)).fetchone()
        return dict(row)
    finally:
        conn.close()


def list_feedback(id_profil: str | None = None, db_path: Path | None = None) -> list[dict[str, Any]]:
    conn = _get_conn(db_path)
    try:
        if id_profil:
            rows = conn.execute(
                "SELECT * FROM feedback WHERE id_profil = ? ORDER BY date_feedback DESC", (id_profil,)
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM feedback ORDER BY date_feedback DESC").fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def toggle_favorite(id_profil: str, id_formation: str, db_path: Path | None = None) -> dict[str, Any]:
    conn = _get_conn(db_path)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        existing = conn.execute(
            "SELECT id_favori FROM favoris WHERE id_profil = ? AND id_formation = ?",
            (id_profil, id_formation),
        ).fetchone()
        if existing:
            conn.execute("DELETE FROM favoris WHERE id_favori = ?", (existing["id_favori"],))
            conn.commit()
            return {"status": "removed", "id_profil": id_profil, "id_formation": id_formation}
        conn.execute(
            "INSERT INTO favoris (id_profil, id_formation, created_at) VALUES (?, ?, ?)",
            (id_profil, id_formation, now),
        )
        conn.commit()
        return {"status": "added", "id_profil": id_profil, "id_formation": id_formation}
    finally:
        conn.close()


def list_favorites(id_profil: str, db_path: Path | None = None) -> list[str]:
    conn = _get_conn(db_path)
    try:
        rows = conn.execute(
            "SELECT id_formation FROM favoris WHERE id_profil = ? ORDER BY created_at DESC", (id_profil,)
        ).fetchall()
        return [r["id_formation"] for r in rows]
    finally:
        conn.close()
