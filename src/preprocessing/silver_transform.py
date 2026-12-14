"""Silver layer PySpark pipeline: cleaning, normalization, deduplication, and quality audit."""

from __future__ import annotations

import json
import re
import sys
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, IntegerType, StringType

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import BRONZE_DIR, REPORTS_DIR, SILVER_DIR, ensure_runtime_dirs
from src.ingestion.reference_catalog_data import VERIFIED_PRIVATE_ESTABLISHMENTS
from src.spark_session import get_spark_session

CITY_TO_REGION = {
    "Rabat": "Rabat-Salé-Kénitra",
    "Salé": "Rabat-Salé-Kénitra",
    "Kénitra": "Rabat-Salé-Kénitra",
    "Témara": "Rabat-Salé-Kénitra",
    "Casablanca": "Casablanca-Settat",
    "Mohammedia": "Casablanca-Settat",
    "El Jadida": "Casablanca-Settat",
    "Settat": "Casablanca-Settat",
    "Berrechid": "Casablanca-Settat",
    "Sidi Bennour": "Casablanca-Settat",
    "Fès": "Fès-Meknès",
    "Meknès": "Fès-Meknès",
    "Taza": "Fès-Meknès",
    "Ifrane": "Fès-Meknès",
    "Marrakech": "Marrakech-Safi",
    "Safi": "Marrakech-Safi",
    "Essaouira": "Marrakech-Safi",
    "El Kelaa des Sraghna": "Marrakech-Safi",
    "Ben Guerir": "Marrakech-Safi",
    "Chichaoua": "Marrakech-Safi",
    "Agadir": "Souss-Massa",
    "Ait Melloul": "Souss-Massa",
    "Taroudant": "Souss-Massa",
    "Oujda": "Oriental",
    "Nador": "Oriental",
    "Berkane": "Oriental",
    "Saidia": "Oriental",
    "Tanger": "Tanger-Tétouan-Al Hoceïma",
    "Tétouan": "Tanger-Tétouan-Al Hoceïma",
    "Al Hoceima": "Tanger-Tétouan-Al Hoceïma",
    "Larache": "Tanger-Tétouan-Al Hoceïma",
    "Ksar El Kebir": "Tanger-Tétouan-Al Hoceïma",
    "Chefchaouen": "Tanger-Tétouan-Al Hoceïma",
    "Béni Mellal": "Béni Mellal-Khénifra",
    "Khouribga": "Béni Mellal-Khénifra",
    "Khénifra": "Béni Mellal-Khénifra",
    "Fquih Ben Salah": "Béni Mellal-Khénifra",
    "Errachidia": "Drâa-Tafilalet",
    "Ouarzazate": "Drâa-Tafilalet",
    "Guelmim": "Guelmim-Oued Noun",
    "Laâyoune": "Laâyoune-Sakia El Hamra",
    "Es-Semara": "Laâyoune-Sakia El Hamra",
    "Dakhla": "Dakhla-Oued Ed-Dahab",
}

REGION_NORMALIZATION = {
    "Tanger-Tetouan-Al Hoceima": "Tanger-Tétouan-Al Hoceïma",
    "Rabat-Salé-Kénitra": "Rabat-Salé-Kénitra",
    "Casablanca-Settat": "Casablanca-Settat",
    "Fès-Meknès": "Fès-Meknès",
    "Marrakech-Safi": "Marrakech-Safi",
    "Souss-Massa": "Souss-Massa",
    "Oriental": "Oriental",
    "Béni Mellal-Khénifra": "Béni Mellal-Khénifra",
    "Drâa-Tafilalet": "Drâa-Tafilalet",
    "Guelmim-Oued Noun": "Guelmim-Oued Noun",
    "Laâyoune-Sakia El Hamra": "Laâyoune-Sakia El Hamra",
    "Dakhla-Oued Ed-Dahab": "Dakhla-Oued Ed-Dahab",
}

CITY_SYNONYMS = {
    "feg guelmim": "Guelmim",
    "berkene": "Berkane",
    "kssar el kebir": "Ksar El Kebir",
    "kssar el kébir": "Ksar El Kebir",
    "el kelaa des sraghna": "El Kelaa des Sraghna",
    "el kelâa des sraghna": "El Kelaa des Sraghna",
    "laayoune": "Laâyoune",
    "beni mellal": "Béni Mellal",
    "kenitra": "Kénitra",
    "fes": "Fès",
    "meknes": "Meknès",
    "tetouan": "Tétouan",
    "sale": "Salé",
    "khenifra": "Khénifra",
    "benguerir": "Ben Guerir",
}

RESEARCH_INSTITUTES_ABR = {"IS Rabat", "IERA Rabat", "IUEAEMIA Rabat"}


def _strip_accents(text: str) -> str:
    nfkd = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in nfkd if not unicodedata.combining(ch))


def _clean_text(val: str | None) -> str | None:
    if val is None:
        return None
    s = str(val).replace("\ufeff", "").replace("\u200b", "").strip()
    s = re.sub(r"\s+", " ", s)
    if s.upper() in {"", "NULL", "NAN", "NONE", "N/A", "-"}:
        return None
    return s


def _normalize_city(raw_city: str | None, prov: str | None = None) -> str | None:
    city = _clean_text(raw_city)
    if not city:
        return None
    # Strip MENPS commune suffixes like "(Mun.)", "(Arrond.)", "(AC)"
    city = re.sub(r"\s*\((?:Mun\.|Arrond\.|AC|Commune)\)\s*", "", city, flags=re.IGNORECASE).strip()

    prov_clean = _clean_text(prov) or ""
    low_prov = _strip_accents(prov_clean).lower()
    low_city = _strip_accents(city).lower()

    if "casablanca" in low_prov or low_city in {
        "anfa", "mers-sultan", "sidi belyout", "ain-chock", "ain-sebaa",
        "hay-hassani", "el maarif", "assoukhour assawda", "al fida", "sidi bernoussi",
        "ben m'sick", "moulay rachid", "sbata", "roches noires", "sidi moumen",
    }:
        return "Casablanca"
    if "rabat" in low_prov or low_city in {"agdal ryad", "hassan", "youssoufia", "souissi", "touarga", "yaacoub el mansour"}:
        return "Rabat"
    if "fes" in low_prov or low_city in {"fes-medina", "agdal", "saiss", "zouagha", "jnan el ouard", "el mariniyine"}:
        return "Fès"
    if "marrakech" in low_prov or low_city in {"gueliz", "menara", "marrakech-medina", "sidi youssef ben ali", "ennakhil"}:
        return "Marrakech"
    if "tanger" in low_prov or low_city in {"tanger-medina", "beni makada", "charf-mgogha", "charf-souani"}:
        return "Tanger"
    if "sale" in low_prov or low_city in {"tabriquet", "bettana", "layayda", "hssaine"}:
        return "Salé"

    if low_city in CITY_SYNONYMS:
        return CITY_SYNONYMS[low_city]
    for k, v in CITY_TO_REGION.items():
        if _strip_accents(k).lower() == low_city:
            return k
    return city


def _infer_region(city: str | None, raw_region: str | None = None) -> str:
    reg = _clean_text(raw_region)
    if reg:
        if reg in REGION_NORMALIZATION:
            return REGION_NORMALIZATION[reg]
        low = _strip_accents(reg).lower()
        for k, v in REGION_NORMALIZATION.items():
            if _strip_accents(k).lower() == low:
                return v
    if city and city in CITY_TO_REGION:
        return CITY_TO_REGION[city]
    return "Non renseignée"


def _infer_univ_type(name: str, abr: str) -> str:
    upper = f"{abr} {name}".upper()
    if abr in RESEARCH_INSTITUTES_ABR or "RECHERCHES" in upper or "INSTITUT SCIENTIFIQUE" in upper:
        return "Institut de Recherche"
    for key in ["ENSIASD", "ENSIAD", "ENSIAS", "ENSAM", "ENSEM", "ENSAD", "ENSA", "EMI", "ENSC"]:
        if key in upper:
            return key
    if "ENCG" in upper:
        return "ENCG"
    if "ENSET" in upper:
        return "ENSET"
    if "EST" in upper and ("TECHNOLOGIE" in upper or abr.startswith("EST")):
        return "EST"
    if "FST" in upper:
        return "FST"
    if "FMPMD" in upper or "FMP" in upper or "MEDECINE ET DE PHARMACIE" in upper or "MÉDECINE" in upper:
        return "FMP"
    if "FMD" in upper:
        return "FMD"
    if "FSJES" in upper:
        return "FSJES"
    if "FSJP" in upper:
        return "FSJP"
    if "FEG" in upper:
        return "FEG"
    if "FLSH" in upper:
        return "FLSH"
    if "FLASH" in upper:
        return "FLASH"
    if "FLLA" in upper:
        return "FLLA"
    if "FSHS" in upper:
        return "FSHS"
    if "ESEF" in upper or "FSE" in upper:
        return "ESEF"
    if "ENS " in upper or abr.startswith("ENS "):
        return "ENS"
    if "FSA" in upper:
        return "FSA"
    if "FS " in upper or abr.startswith("FS "):
        return "FS"
    if "FP " in upper or abr.startswith("FP "):
        return "FP"
    if "ISSS" in upper or "ISS" in upper or "IMS" in upper:
        return "Institut Spécialisé"
    return "Établissement Universitaire"


def _canonical_key(name: str, city: str | None) -> str:
    txt = _strip_accents(name).lower()
    txt = re.sub(r"[^a-z0-9]+", " ", txt).strip()
    c = _strip_accents(city or "").lower().strip()
    return f"{txt}::{c}"


def run_silver_pipeline(spark: SparkSession | None = None) -> dict:
    """Transform Bronze Parquet tables into clean, deduplicated Silver Parquet tables."""
    ensure_runtime_dirs()
    own_spark = spark is None
    if spark is None:
        spark = get_spark_session("AcademicPath-Silver")

    quality_report: dict = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "bronze_counts": {},
        "cleaning_actions": [],
        "prive_menps_audit": {},
        "silver_counts": {},
    }

    # 1. Audit prive_menps (K-12 vs higher ed check)
    menps_df = spark.read.parquet(str(BRONZE_DIR / "prive_menps"))
    menps_total = menps_df.count()
    menps_dedup = menps_df.dropDuplicates(["NOM_ETABL", "LL_COM", "AdresseL"]).count()
    menps_sup_kw = menps_df.filter(
        F.lower(F.col("NOM_ETABL")).rlike(r"(universit|sup[eé]rieur|ing[eé]nieur|bts|cpge|institut sup)")
    ).count()
    quality_report["bronze_counts"]["prive_menps"] = menps_total
    quality_report["prive_menps_audit"] = {
        "total_rows": menps_total,
        "exact_duplicates_removed": menps_total - menps_dedup,
        "rows_matching_higher_ed_keywords": menps_sup_kw,
        "decision": "Exclu du catalogue enseignement supérieur Gold : fichier MENPS composé majoritairement d'établissements scolaires (primaire/collège/lycée). Les CPGE privées proviennent du fichier dédié cpge_prive.xlsx et le supérieur privé du référentiel vérifié.",
    }

    # Clean UDF-free via Python collection on small higher-ed tables (< 400 rows total)
    # after reading through Spark Parquet, then write back as typed Silver Spark DataFrame.
    clean_records: list[dict] = []
    seen_keys: dict[str, int] = {}

    # 2. Process universites_publiques (165 rows)
    univ_df = spark.read.parquet(str(BRONZE_DIR / "universites_publiques"))
    quality_report["bronze_counts"]["universites_publiques"] = univ_df.count()
    univ_nulls_before = {
        c: univ_df.filter(F.col(c).isNull() | (F.trim(F.col(c)) == "") | (F.upper(F.col(c)) == "NULL")).count()
        for c in ["Ville", "Adresse", "Téléphone", "Fax"]
    }

    for row in univ_df.collect():
        d = row.asDict()
        nom = _clean_text(d.get("Etablissement")) or ""
        abr = _clean_text(d.get("Etablissement_Abr")) or nom
        abr = abr.replace("ENSlASD", "ENSIASD")
        univ_nom = _clean_text(d.get("Université"))
        if univ_nom:
            univ_nom = re.sub(r"\s*-\s*$", "", univ_nom).strip()
        raw_ville = _clean_text(d.get("Ville"))
        # Specific documented fix: ENSA Safi had Ville="Marrakech" in raw file
        if "ENSA Safi" in abr or "Appliquées Safi" in nom:
            ville = "Safi"
        else:
            ville = _normalize_city(raw_ville)
        region = _infer_region(ville)
        etype = _infer_univ_type(nom, abr)
        is_research = abr in RESEARCH_INSTITUTES_ABR
        effectifs_raw = _clean_text(d.get("Effectifs_des_Etudiants_2023_2024"))
        effectifs = int(float(effectifs_raw)) if effectifs_raw and effectifs_raw.replace(".", "", 1).isdigit() else None

        rec = {
            "nom_officiel": nom,
            "sigle": abr,
            "secteur": "public",
            "type_etablissement": etype,
            "voies_proposees": etype,
            "universite_rattachement": univ_nom,
            "ville": ville,
            "region": region,
            "adresse": _clean_text(d.get("Adresse")),
            "telephone": _clean_text(d.get("Téléphone")),
            "site_web": None,
            "effectifs_2023_2024": effectifs,
            "statut_autorisation": "public",
            "est_institut_recherche": is_research,
            "source_id": d.get("_source_id"),
            "source_url": d.get("_fiche_url"),
            "date_verification": "2026-12-05",
        }
        key = _canonical_key(nom, ville)
        seen_keys[key] = len(clean_records)
        clean_records.append(rec)

    # 3. Process CPGE Public, CPGE Privé, BTS Public (merge identical physical high schools hosting both CPGE & BTS)
    menps_higher_sources = [
        ("cpge_public", "public", "CPGE", "public"),
        ("cpge_prive", "prive", "CPGE", "autorise"),
        ("bts_public", "public", "BTS", "public"),
    ]
    merged_cpge_bts = 0
    for tbl, secteur, voie, statut_aut in menps_higher_sources:
        sdf = spark.read.parquet(str(BRONZE_DIR / tbl))
        quality_report["bronze_counts"][tbl] = sdf.count()
        for row in sdf.collect():
            d = row.asDict()
            nom = _clean_text(d.get("NOM_ETABL")) or ""
            ville = _normalize_city(d.get("LL_COM"), d.get("LL_PROV"))
            region = _infer_region(ville, d.get("LL_REG"))
            key = f"{_canonical_key(nom, ville)}::{secteur}"
            if key in seen_keys:
                idx = seen_keys[key]
                existing_voies = set(clean_records[idx]["voies_proposees"].split(","))
                if voie not in existing_voies:
                    existing_voies.add(voie)
                    clean_records[idx]["voies_proposees"] = ",".join(sorted(existing_voies))
                    clean_records[idx]["type_etablissement"] = "/".join(sorted(existing_voies))
                    clean_records[idx]["source_id"] = f"{clean_records[idx]['source_id']},{d.get('_source_id')}"
                    merged_cpge_bts += 1
                continue

            rec = {
                "nom_officiel": nom,
                "sigle": nom[:40],
                "secteur": secteur,
                "type_etablissement": voie,
                "voies_proposees": voie,
                "universite_rattachement": "MENPS (Post-Bac)" if secteur == "public" else "MENPS (Privé Post-Bac)",
                "ville": ville,
                "region": region,
                "adresse": _clean_text(d.get("AdresseL")),
                "telephone": None,
                "site_web": None,
                "effectifs_2023_2024": None,
                "statut_autorisation": statut_aut,
                "est_institut_recherche": False,
                "source_id": d.get("_source_id"),
                "source_url": d.get("_fiche_url"),
                "date_verification": "2026-12-05",
            }
            seen_keys[key] = len(clean_records)
            clean_records.append(rec)

    # 4. Process Formation des Cadres (2014) - filter out duplicates already in 2024-2025 universities
    # Keep distinct Grandes Écoles (EHTP, AIAC, ISCAE, ENA, ISPM, ISEM, ESITH, INPT, IAV, etc.)
    cadres_dedup_skipped = 0
    for tbl, cat_label in [
        ("formation_cadres_sci", "Grande École / Cadres Scientifique"),
        ("formation_cadres_eco", "Grande École / Cadres Économie & Gestion"),
        ("formation_cadres_ped", "Formation Pédagogique"),
    ]:
        sdf = spark.read.parquet(str(BRONZE_DIR / tbl))
        quality_report["bronze_counts"][tbl] = sdf.count()
        for row in sdf.collect():
            d = row.asDict()
            nom = _clean_text(d.get("Nom")) or ""
            ville = _normalize_city(d.get("Ville"))
            low_nom = _strip_accents(nom).lower()
            # Skip establishments already represented in 2024-2025 universities list
            if any(
                k in low_nom
                for k in ["ecole normale superieur", "ensias", "ecole mohammadia", "arts et metiers", "roi fahd", "faculte des sciences de l'education"]
            ):
                cadres_dedup_skipped += 1
                continue
            key = _canonical_key(nom, ville)
            if key in seen_keys:
                cadres_dedup_skipped += 1
                continue

            # Determine specific engineering/management sigle if recognized
            sigle = nom
            for cand_sigle, kw in [
                ("EHTP", "travaux publics"),
                ("AIAC", "aviation civile"),
                ("ISCAE", "commerce et d'administration"),
                ("ENA", "nationale d'administration"),
                ("ISPM", "pêches maritimes"),
                ("ISEM", "études maritimes"),
                ("ESITH", "textile"),
                ("INPT", "postes et télécommunications"),
                ("INSEA", "statistique"),
                ("IAV", "agronomique"),
                ("ENSMR", "industrie minérale"),
            ]:
                if kw in low_nom or kw in nom.lower():
                    sigle = cand_sigle
                    break

            etype = "ISCAE" if sigle == "ISCAE" else (sigle if sigle in {"EHTP", "AIAC", "INPT"} else cat_label)
            rec = {
                "nom_officiel": nom,
                "sigle": sigle,
                "secteur": "public",
                "type_etablissement": etype,
                "voies_proposees": etype,
                "universite_rattachement": "Établissement de Formation des Cadres (Hors Université)",
                "ville": ville,
                "region": _infer_region(ville),
                "adresse": _clean_text(d.get("Adresse")),
                "telephone": _clean_text(d.get("Téléphone")),
                "site_web": _clean_text(d.get("Site_web")),
                "effectifs_2023_2024": None,
                "statut_autorisation": "public",
                "est_institut_recherche": False,
                "source_id": d.get("_source_id"),
                "source_url": d.get("_fiche_url"),
                "date_verification": "2026-12-05",
            }
            seen_keys[key] = len(clean_records)
            clean_records.append(rec)

    # 5. Append verified private higher-education establishments
    for priv in VERIFIED_PRIVATE_ESTABLISHMENTS:
        rec = {
            "nom_officiel": priv["nom_officiel"],
            "sigle": priv["sigle"],
            "secteur": "prive",
            "type_etablissement": priv["type_etablissement"],
            "voies_proposees": "PRIV_BIZ" if "Management" in priv["type_etablissement"] else "PRIV_ENG_UNIV",
            "universite_rattachement": priv["universite_rattachement"],
            "ville": priv["ville"],
            "region": priv["region"],
            "adresse": priv["adresse"],
            "telephone": None,
            "site_web": priv["source_url"],
            "effectifs_2023_2024": None,
            "statut_autorisation": priv["statut_autorisation"],
            "est_institut_recherche": False,
            "source_id": priv["source_id"],
            "source_url": priv["source_url"],
            "date_verification": priv["date_verification"],
        }
        clean_records.append(rec)

    # Assign stable deterministic IDs
    for idx, rec in enumerate(clean_records, start=1):
        rec["id_etablissement"] = f"ETAB-{idx:04d}"

    silver_etab_df = spark.createDataFrame(clean_records)
    silver_etab_df = silver_etab_df.select(
        F.col("id_etablissement").cast(StringType()),
        F.col("nom_officiel").cast(StringType()),
        F.col("sigle").cast(StringType()),
        F.col("secteur").cast(StringType()),
        F.col("type_etablissement").cast(StringType()),
        F.col("voies_proposees").cast(StringType()),
        F.col("universite_rattachement").cast(StringType()),
        F.col("ville").cast(StringType()),
        F.col("region").cast(StringType()),
        F.col("adresse").cast(StringType()),
        F.col("telephone").cast(StringType()),
        F.col("site_web").cast(StringType()),
        F.col("effectifs_2023_2024").cast(IntegerType()),
        F.col("statut_autorisation").cast(StringType()),
        F.col("est_institut_recherche").cast(BooleanType()),
        F.col("source_id").cast(StringType()),
        F.col("source_url").cast(StringType()),
        F.col("date_verification").cast(StringType()),
    )
    silver_etab_df.write.mode("overwrite").parquet(str(SILVER_DIR / "etablissement"))

    silver_count = silver_etab_df.count()
    silver_nulls_after = {
        c: silver_etab_df.filter(F.col(c).isNull()).count()
        for c in ["ville", "region", "adresse", "telephone", "site_web", "effectifs_2023_2024"]
    }
    quality_report["silver_counts"]["etablissement"] = silver_count
    quality_report["silver_nulls"] = silver_nulls_after
    quality_report["universites_raw_nulls_before"] = univ_nulls_before
    quality_report["cleaning_actions"] = [
        "Suppression du BOM UTF-8 (\\ufeff) et normalisation des espaces dans tous les champs texte",
        "Conversion des chaînes 'NULL', 'nan', '-' en vraies valeurs SQL NULL (ex: cpge_prive AdresseL='NULL')",
        "Normalisation des noms de villes (ex: 'FEG Guelmim' -> 'Guelmim', 'Berkene' -> 'Berkane', 'Agadir (Mun.)' -> 'Agadir', arrondissements Casablanca/Rabat/Fès/Marrakech/Tanger -> ville principale, correction ENSA Safi)",
        "Mapping déterministe vers les 12 régions officielles du Maroc",
        f"Fusion des établissements physiques proposant à la fois CPGE et BTS ({merged_cpge_bts} fusions)",
        f"Déduplication des établissements de formation des cadres 2014 déjà rattachés aux universités 2024-2025 ({cadres_dedup_skipped} doublons évités)",
        "Marquage explicite des 3 instituts de recherche scientifique (IS Rabat, IERA Rabat, IUEAEMIA Rabat) via est_institut_recherche=True",
        f"Exclusion auditée de prive_menps ({menps_total} lignes scolaires K-12 dont 1 doublon exact)",
    ]

    (REPORTS_DIR / "data_quality_report.json").write_text(
        json.dumps(quality_report, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    md = [
        "# Rapport de Qualité des Données (Bronze -> Silver)",
        "",
        f"Date d'exécution : `{quality_report['generated_at']}`",
        "",
        "## 1. Volumétrie Bronze vs Silver",
        "",
        f"- Total établissements Silver unifiés (supérieur & post-bac) : **{silver_count}**",
        f"- Audit `prive_menps` : **{menps_total}** lignes brutes, **{menps_total - menps_dedup}** doublon exact détecté, **{menps_sup_kw}** lignes contenant un mot-clé supérieur/post-bac -> exclu du catalogue supérieur Gold (les CPGE privées proviennent de `cpge_prive.xlsx`).",
        "",
        "## 2. Règles de nettoyage et déduplication appliquées",
        "",
    ] + [f"- {act}" for act in quality_report["cleaning_actions"]] + [
        "",
        "## 3. Valeurs NULL résiduelles (conservées sans invention)",
        "",
    ] + [f"- `{k}` : {v} valeurs NULL" for k, v in silver_nulls_after.items()]

    (REPORTS_DIR / "data_quality_report.md").write_text("\n".join(md), encoding="utf-8")
    print(f"[SILVER] Wrote {silver_count} cleaned establishments to {SILVER_DIR / 'etablissement'}")

    if own_spark:
        spark.stop()
    return quality_report


if __name__ == "__main__":
    run_silver_pipeline()
