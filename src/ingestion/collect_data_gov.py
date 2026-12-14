"""Controlled data collection from data.gov.ma (CKAN API).

Downloads the official datasets listed in the project specification into
data/raw/ without altering them, and generates a complete provenance
inventory (JSON + Markdown) with exact URLs, producers, licenses,
download timestamps, and SHA-256 checksums.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

CKAN_PACKAGE_SHOW = "https://data.gov.ma/data/api/3/action/package_show"

# Datasets explicitly scoped in AcademicPath_Cahier_de_projet_detaille.docx
TARGET_DATASETS = [
    {
        "id_source": "SRC-UNIV-PUB-2025",
        "slug": "etablissements-de-l-enseignement-superieur-universitaire-public-ouverts",
        "role": "Établissements de l'enseignement supérieur universitaire public (2024-2025)",
        "secteur_cible": "public",
        "categorie": "universites_publiques",
        "resource_index": 0,
    },
    {
        "id_source": "SRC-CPGE-PUB-2026",
        "slug": "liste-des-etablissements-publics-cpge-2013-2014",
        "role": "Liste des établissements publics CPGE (Juillet 2026)",
        "secteur_cible": "public",
        "categorie": "cpge_public",
        "resource_index": 0,
    },
    {
        "id_source": "SRC-CPGE-PRIV-2026",
        "slug": "liste-des-etablissements-prive-cpge",
        "role": "Liste des établissements privés CPGE (Juillet 2026)",
        "secteur_cible": "prive",
        "categorie": "cpge_prive",
        "resource_index": 0,
    },
    {
        "id_source": "SRC-BTS-PUB-2026",
        "slug": "liste-des-etablissements-publics-bts-2013-2014",
        "role": "Liste des établissements publics BTS (Juillet 2026)",
        "secteur_cible": "public",
        "categorie": "bts_public",
        "resource_index": 0,
    },
    {
        "id_source": "SRC-PRIV-MENPS-2026",
        "slug": "liste-des-etablissements-prives-2023",
        "role": "Liste des établissements privés MENPS (à vérifier : scolaire vs supérieur)",
        "secteur_cible": "prive",
        "categorie": "prive_menps",
        "resource_index": 0,
    },
    {
        "id_source": "SRC-CADRES-SCI-2014",
        "slug": "etablissements-de-formation-des-cadres-formation-scientifique-et-technique-2014",
        "role": "Établissements de formation des cadres - Formation scientifique et technique (2014, historique)",
        "secteur_cible": "public",
        "categorie": "formation_cadres_sci",
        "resource_index": 0,
    },
    {
        "id_source": "SRC-CADRES-ECO-2014",
        "slug": "etablissements-de-formation-des-cadres-formation-economique-juridique-administrative-et-sociale-2014",
        "role": "Établissements de formation des cadres - Économique, juridique, administrative et sociale (2014, historique)",
        "secteur_cible": "public",
        "categorie": "formation_cadres_eco",
        "resource_index": 0,
    },
    {
        "id_source": "SRC-CADRES-PED-2014",
        "slug": "etablissements-de-formation-des-cadres-formation-pedagogique-2014",
        "role": "Établissements de formation des cadres - Formation pédagogique (2014, historique)",
        "secteur_cible": "public",
        "categorie": "formation_cadres_ped",
        "resource_index": 0,
    },
]


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def collect_all(project_root: Path | None = None) -> list[dict[str, Any]]:
    """Fetch metadata and download target datasets from data.gov.ma."""
    if project_root is None:
        project_root = Path(__file__).resolve().parents[2]

    raw_dir = project_root / "data" / "raw"
    reports_dir = project_root / "reports"
    raw_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    inventory: list[dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for target in TARGET_DATASETS:
        slug = target["slug"]
        print(f"[COLLECT] Fetching metadata for {slug}...")
        resp = requests.get(CKAN_PACKAGE_SHOW, params={"id": slug}, timeout=30)
        resp.raise_for_status()
        pkg = resp.json()["result"]

        resources = pkg.get("resources", [])
        if not resources:
            print(f"  [WARN] No resources found for {slug}")
            continue

        res = resources[target["resource_index"]]
        res_url = res["url"]
        ext = os.path.splitext(res_url.split("?")[0])[1].lower() or f".{res.get('format', 'xlsx').lower()}"
        local_filename = f"{target['categorie']}{ext}"
        local_path = raw_dir / local_filename

        print(f"  -> Downloading {res_url} -> {local_path.name}")
        dl = requests.get(res_url, timeout=60)
        dl.raise_for_status()
        local_path.write_bytes(dl.content)

        org = pkg.get("organization") or {}
        record = {
            "id_source": target["id_source"],
            "slug": slug,
            "titre": pkg.get("title"),
            "role": target["role"],
            "secteur_cible": target["secteur_cible"],
            "organisme": org.get("title") or org.get("name"),
            "fiche_url": f"https://data.gov.ma/data/fr/dataset/{slug}",
            "resource_name": res.get("name"),
            "resource_url": res_url,
            "licence": pkg.get("license_title") or pkg.get("license_id"),
            "licence_url": pkg.get("license_url"),
            "date_publication": pkg.get("metadata_modified") or pkg.get("metadata_created"),
            "version": pkg.get("version") or "",
            "date_telechargement": now_iso,
            "format": (res.get("format") or ext.lstrip(".")).upper(),
            "fichier_local": f"data/raw/{local_filename}",
            "taille_octets": local_path.stat().st_size,
            "sha256": _sha256_file(local_path),
            "notes": pkg.get("notes", ""),
        }
        inventory.append(record)

    inv_json_path = raw_dir / "sources_inventory.json"
    inv_json_path.write_text(json.dumps(inventory, indent=2, ensure_ascii=False), encoding="utf-8")

    # Also write human-readable Markdown inventory for the report
    md_lines = [
        "# Inventaire des sources officielles (data.gov.ma)",
        "",
        f"Date de collecte : `{now_iso}`",
        "",
        "| ID Source | Titre | Producteur | Format | Licence | Fichier local | Fiche officielle |",
        "|---|---|---|---|---|---|---|",
    ]
    for rec in inventory:
        md_lines.append(
            f"| `{rec['id_source']}` | {rec['titre']} | {rec['organisme']} | "
            f"{rec['format']} | {rec['licence']} | `{rec['fichier_local']}` | "
            f"[Fiche data.gov.ma]({rec['fiche_url']}) |"
        )
    (reports_dir / "inventaire_sources.md").write_text("\n".join(md_lines), encoding="utf-8")
    print(f"[COLLECT] Done. {len(inventory)} sources inventoried.")
    return inventory


if __name__ == "__main__":
    collect_all()
