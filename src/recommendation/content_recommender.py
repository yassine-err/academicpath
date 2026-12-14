"""Explainable Content-Based Recommendation Engine & Multi-Step Pathway Builder.

Uses Gold Parquet tables (catalogue_unifie, passerelle, formations_clusters)
via PySpark or Pandas-over-Parquet for fast API responses while preserving
exact Spark schema semantics, accreditation rules, and provenance.
"""

from __future__ import annotations

import json
import re
import sys
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import GOLD_DIR, REPORTS_DIR

WEIGHTS = {
    "competences": 0.30,
    "interets": 0.25,
    "niveau_filiere": 0.20,
    "objectifs": 0.15,
    "preferences": 0.10,
}

STOPWORDS_FR = {
    "de", "du", "des", "la", "le", "les", "et", "en", "au", "aux", "un", "une",
    "pour", "par", "avec", "dans", "sur", "vers", "ou", "a", "d", "l",
}


def _norm(text: str | None) -> str:
    if not text:
        return ""
    s = unicodedata.normalize("NFKD", str(text))
    s = "".join(ch for ch in s if not unicodedata.combining(ch)).lower()
    return re.sub(r"\s+", " ", s).strip()


def _tokenize(text: str | None) -> set[str]:
    cleaned = _norm(text)
    if not cleaned:
        return set()
    tokens = re.findall(r"[a-z0-9+#]{2,}", cleaned)
    # Basic French stem-like expansion for common academic terms
    expanded = set()
    for t in tokens:
        if t in STOPWORDS_FR:
            continue
        expanded.add(t)
        if len(t) > 5 and t.endswith("s"):
            expanded.add(t[:-1])
        if t in {"ia", "ai"}:
            expanded.update({"ia", "intelligence", "artificielle"})
        if t in {"data", "donnees"}:
            expanded.update({"data", "donnees", "big"})
        if t in {"dev", "developpement", "programmation"}:
            expanded.update({"developpement", "programmation", "logiciel"})
        if t in {"finance", "financier", "comptabilite"}:
            expanded.update({"finance", "comptabilite", "audit", "gestion"})
        if t in {"medecine", "sante", "biologie"}:
            expanded.update({"medecine", "sante", "biologie", "svt"})
    return expanded


def _jaccard_overlap(student_tokens: set[str], target_tokens: set[str]) -> tuple[float, list[str]]:
    if not student_tokens or not target_tokens:
        return 0.0, []
    matched = sorted(student_tokens & target_tokens)
    if not matched:
        return 0.0, []
    # Ratio relative to student query size (capped at 1.0) rewards matching core user keywords
    score = min(1.0, len(matched) / max(1.0, min(len(student_tokens), 5)))
    return score, matched


def _is_accreditation_valid(row: dict, reference_date: str = "2026-12-05") -> bool:
    statut = _norm(row.get("statut_accreditation"))
    if statut != "valide":
        return False
    date_fin = row.get("date_fin_accreditation")
    if date_fin and str(date_fin) < reference_date:
        return False
    return True


def _is_filiere_compatible(student_filiere: str, required_filieres: str | None) -> tuple[bool, float]:
    if not student_filiere or not required_filieres:
        return True, 0.7
    req_norm = _norm(required_filieres)
    if "toutes filieres" in req_norm:
        return True, 0.9
    stu_norm = _norm(student_filiere)
    stu_tokens = _tokenize(student_filiere)

    # Check direct substring or token overlap
    for opt in [o.strip() for o in req_norm.split(";") if o.strip()]:
        if stu_norm in opt or opt in stu_norm:
            return True, 1.0
        opt_tokens = _tokenize(opt)
        if stu_tokens & opt_tokens:
            return True, 0.85

    # Common Moroccan equivalence rules
    if any(k in stu_norm for k in ["math", "sm", "mp", "smi", "mip"]) and any(
        k in req_norm for k in ["mathematiques", "physiques", "mp", "smi", "informatique"]
    ):
        return True, 0.85
    if any(k in stu_norm for k in ["pc", "physique", "svt"]) and any(
        k in req_norm for k in ["physiques", "vie et de la terre", "techniques"]
    ):
        return True, 0.85
    if any(k in stu_norm for k in ["eco", "gestion", "comptab"]) and any(
        k in req_norm for k in ["economiques", "gestion", "finance"]
    ):
        return True, 0.90
    if any(k in stu_norm for k in ["dut", "bts", "deug", "deust", "cpge"]) and any(
        k in req_norm for k in ["informatique", "cpge", "mp", "psi", "reseaux", "economie"]
    ):
        return True, 0.80

    return False, 0.15


class AcademicRecommender:
    """Content-based recommender and pathway builder backed by Gold Parquet tables."""

    def __init__(self, gold_dir: Path | None = None):
        self.gold_dir = gold_dir or GOLD_DIR
        self.catalogue_df = pd.read_parquet(self.gold_dir / "catalogue_unifie")
        self.passerelle_df = pd.read_parquet(self.gold_dir / "passerelle")
        clusters_path = self.gold_dir / "formations_clusters"
        if clusters_path.exists():
            cl_df = pd.read_parquet(clusters_path)[["id_formation", "cluster_id", "cluster_label"]]
            self.catalogue_df = self.catalogue_df.merge(cl_df, on="id_formation", how="left")
        else:
            self.catalogue_df["cluster_id"] = None
            self.catalogue_df["cluster_label"] = None

    def reload(self) -> None:
        self.__init__(self.gold_dir)

    def recommend(
        self,
        profile: dict[str, Any],
        top_k: int = 10,
        include_non_verified: bool = False,
    ) -> dict[str, Any]:
        """Compute explainable top-K formation recommendations for a student profile."""
        niveau = profile.get("niveau_actuel", "Bac")
        filiere = profile.get("filiere", "")
        competences_txt = " ".join(
            [
                str(profile.get("competences", "")),
                str(profile.get("matieres_preferees", "")),
            ]
        )
        interets_txt = str(profile.get("interets", ""))
        objectif_txt = str(profile.get("objectif_professionnel", ""))
        ville_pref = _norm(profile.get("ville_preferee"))
        region_pref = _norm(profile.get("region_preferee"))
        secteur_pref = _norm(profile.get("secteur_prefere", "indifferent"))

        stu_comp_tok = _tokenize(competences_txt)
        stu_int_tok = _tokenize(interets_txt)
        stu_obj_tok = _tokenize(objectif_txt)

        candidates = []
        excluded_accred = 0
        excluded_level = 0
        excluded_prereq = 0

        for _, row_s in self.catalogue_df.iterrows():
            row = row_s.to_dict()
            accred_ok = _is_accreditation_valid(row)
            if not accred_ok and not include_non_verified:
                excluded_accred += 1
                continue

            # Level compatibility filter
            if _norm(row.get("niveau_acces")) != _norm(niveau):
                excluded_level += 1
                continue

            # Prerequisite filiere compatibility
            filiere_ok, s_filiere = _is_filiere_compatible(filiere, row.get("filiere_requise"))
            if not filiere_ok:
                excluded_prereq += 1
                continue

            # Sub-scores
            comp_target = _tokenize(f"{row.get('competences_associees', '')} {row.get('matieres_requises', '')}")
            s_comp, matched_comp = _jaccard_overlap(stu_comp_tok, comp_target)

            int_target = _tokenize(f"{row.get('domaine', '')} {row.get('specialite', '')} {row.get('nom_formation', '')}")
            s_int, matched_int = _jaccard_overlap(stu_int_tok, int_target)

            obj_target = _tokenize(f"{row.get('debouches_professionnels', '')} {row.get('specialite', '')}")
            s_obj, matched_obj = _jaccard_overlap(stu_obj_tok, obj_target)

            # Preferences score (sector + city/region)
            s_pref = 0.0
            pref_reasons = []
            row_secteur = _norm(row.get("secteur"))
            if secteur_pref in {"", "indifferent", "tous"}:
                s_pref += 0.4
            elif row_secteur == secteur_pref:
                s_pref += 0.5
                pref_reasons.append(f"Secteur préféré ({row.get('secteur')})")

            row_ville = _norm(row.get("ville"))
            row_reg = _norm(row.get("region"))
            if ville_pref and row_ville == ville_pref:
                s_pref += 0.5
                pref_reasons.append(f"Ville souhaitée ({row.get('ville')})")
            elif region_pref and row_reg == region_pref:
                s_pref += 0.35
                pref_reasons.append(f"Région souhaitée ({row.get('region')})")
            elif not ville_pref and not region_pref:
                s_pref += 0.3

            s_pref = min(1.0, s_pref)

            total_score = (
                WEIGHTS["competences"] * s_comp
                + WEIGHTS["interets"] * s_int
                + WEIGHTS["niveau_filiere"] * s_filiere
                + WEIGHTS["objectifs"] * s_obj
                + WEIGHTS["preferences"] * s_pref
            )

            reasons = [f"Niveau d'accès compatible ({row.get('niveau_acces')}) et filière compatible"]
            if matched_comp:
                reasons.append(f"Compétences/matières alignées : {', '.join(matched_comp[:4])}")
            if matched_int:
                reasons.append(f"Intérêts alignés : {', '.join(matched_int[:4])}")
            if matched_obj:
                reasons.append(f"Débouchés cohérents avec l'objectif : {', '.join(matched_obj[:4])}")
            reasons.extend(pref_reasons)

            missing_info = []
            if pd.isna(row.get("frais_annuels_mad")) or row.get("frais_annuels_mad") is None:
                missing_info.append("Frais annuels non renseignés dans les sources officielles")
            if not accred_ok:
                missing_info.append("Statut d'accréditation non vérifié ou expiré")

            candidates.append(
                {
                    "id_formation": row["id_formation"],
                    "id_etablissement": row["id_etablissement"],
                    "nom_formation": row["nom_formation"],
                    "type_formation": row["type_formation"],
                    "domaine": row["domaine"],
                    "specialite": row["specialite"],
                    "niveau_acces": row["niveau_acces"],
                    "niveau_sortie": row["niveau_sortie"],
                    "duree": int(row["duree"]) if pd.notna(row["duree"]) else None,
                    "diplome_delivre": row["diplome_delivre"],
                    "etablissement": row["etablissement"],
                    "sigle_etablissement": row["sigle_etablissement"],
                    "universite": row["universite"],
                    "ville": row["ville"],
                    "region": row["region"],
                    "secteur": row["secteur"],
                    "statut_autorisation": row["statut_autorisation"],
                    "statut_accreditation": row["statut_accreditation"],
                    "date_fin_accreditation": row["date_fin_accreditation"],
                    "concours": row["concours"],
                    "filiere_requise": row["filiere_requise"],
                    "competences_associees": row["competences_associees"],
                    "debouches_professionnels": row["debouches_professionnels"],
                    "frais_annuels_mad": None if pd.isna(row.get("frais_annuels_mad")) else row.get("frais_annuels_mad"),
                    "source_url": row["source_url"],
                    "date_consultation": row["date_consultation"],
                    "cluster_id": None if pd.isna(row.get("cluster_id")) else int(row["cluster_id"]),
                    "cluster_label": None if pd.isna(row.get("cluster_label")) else row["cluster_label"],
                    "score_compatibilite": round(total_score * 100, 1),
                    "score_breakdown": {
                        "competences": round(s_comp * 100, 1),
                        "interets": round(s_int * 100, 1),
                        "niveau_filiere": round(s_filiere * 100, 1),
                        "objectifs": round(s_obj * 100, 1),
                        "preferences": round(s_pref * 100, 1),
                    },
                    "raisons": reasons,
                    "informations_manquantes": missing_info,
                }
            )

        candidates.sort(key=lambda x: x["score_compatibilite"], reverse=True)
        return {
            "total_eligible": len(candidates),
            "excluded_counts": {
                "accreditation_invalide": excluded_accred,
                "niveau_incompatible": excluded_level,
                "prerequis_incompatibles": excluded_prereq,
            },
            "weights": WEIGHTS,
            "recommendations": candidates[:top_k],
        }

    def build_pathways(
        self,
        start_formation_id: str | None = None,
        start_type: str | None = None,
        region_pref: str | None = None,
        max_steps: int = 3,
    ) -> list[dict[str, Any]]:
        """Build step-by-step academic pathways from official passerelle transitions."""
        if start_formation_id:
            match = self.catalogue_df[self.catalogue_df["id_formation"] == start_formation_id]
            if match.empty:
                return []
            start_row = match.iloc[0].to_dict()
            start_type = start_row["type_formation"]
            start_info = {
                "step": 1,
                "id_formation": start_row["id_formation"],
                "intitule": start_row["nom_formation"],
                "type_formation": start_row["type_formation"],
                "niveau_acces": start_row["niveau_acces"],
                "niveau_sortie": start_row["niveau_sortie"],
                "etablissement": start_row["etablissement"],
                "ville": start_row["ville"],
                "secteur": start_row["secteur"],
                "source_url": start_row["source_url"],
            }
        elif start_type:
            start_info = {
                "step": 1,
                "type_formation": start_type,
                "intitule": f"Formation initiale ({start_type})",
            }
        else:
            return []

        pathways: list[dict[str, Any]] = []
        first_transitions = self.passerelle_df[self.passerelle_df["type_depart"] == start_type]

        for _, tr1_s in first_transitions.iterrows():
            tr1 = tr1_s.to_dict()
            target_type_1 = tr1["type_arrivee"]
            sample_targets_1 = self.catalogue_df[
                (self.catalogue_df["type_formation"] == target_type_1)
                & (self.catalogue_df["statut_accreditation"] == "valide")
            ]
            if region_pref:
                reg_sub = sample_targets_1[sample_targets_1["region"].str.lower() == region_pref.lower()]
                if not reg_sub.empty:
                    sample_targets_1 = reg_sub

            ex_1 = sample_targets_1.head(3)[
                ["id_formation", "nom_formation", "etablissement", "ville", "secteur"]
            ].to_dict(orient="records")

            steps = [
                start_info,
                {
                    "step": 2,
                    "type_formation": target_type_1,
                    "niveau_sortie": tr1["niveau_arrivee"],
                    "transition_conditions": tr1["conditions"],
                    "statut_verification": tr1["statut_verification"],
                    "source_url": tr1["source_url"],
                    "exemples_formations": ex_1,
                },
            ]

            if max_steps >= 3:
                second_transitions = self.passerelle_df[self.passerelle_df["type_depart"] == target_type_1]
                for _, tr2_s in second_transitions.head(1).iterrows():
                    tr2 = tr2_s.to_dict()
                    ex_2 = (
                        self.catalogue_df[
                            (self.catalogue_df["type_formation"] == tr2["type_arrivee"])
                            & (self.catalogue_df["statut_accreditation"] == "valide")
                        ]
                        .head(2)[["id_formation", "nom_formation", "etablissement", "ville", "secteur"]]
                        .to_dict(orient="records")
                    )
                    steps.append(
                        {
                            "step": 3,
                            "type_formation": tr2["type_arrivee"],
                            "niveau_sortie": tr2["niveau_arrivee"],
                            "transition_conditions": tr2["conditions"],
                            "statut_verification": tr2["statut_verification"],
                            "source_url": tr2["source_url"],
                            "exemples_formations": ex_2,
                        }
                    )

            pathways.append(
                {
                    "parcours_titre": " → ".join(s["type_formation"] for s in steps),
                    "steps": steps,
                }
            )

        return pathways

    def evaluate_on_benchmark(self, k: int = 5) -> dict[str, Any]:
        """Evaluate Precision@K, Recall@K, Coverage, and Verified Rate on synthetic benchmark profiles."""
        synthetic_profiles = [
            {
                "id": "BENCH-01",
                "note": "Profil synthétique de test : Bac SM intéressé par IA / Big Data",
                "profile": {
                    "niveau_actuel": "Bac",
                    "filiere": "Sciences Mathématiques",
                    "matieres_preferees": "Mathématiques, Informatique",
                    "competences": "programmation python, algorithmique, mathématiques",
                    "interets": "intelligence artificielle, big data, génie logiciel",
                    "objectif_professionnel": "Data Scientist ou Ingénieur IA",
                    "ville_preferee": "Rabat",
                    "secteur_prefere": "indifferent",
                },
                "expected_domains": ["Informatique, IA & Data", "Sciences & Ingénierie"],
            },
            {
                "id": "BENCH-02",
                "note": "Profil synthétique de test : Bac Sciences Éco finance/management",
                "profile": {
                    "niveau_actuel": "Bac",
                    "filiere": "Sciences Économiques",
                    "matieres_preferees": "Économie, Comptabilité, Mathématiques",
                    "competences": "finance, comptabilité, gestion, analyse",
                    "interets": "audit, finance d'entreprise, management",
                    "objectif_professionnel": "Auditeur financier ou manager",
                    "ville_preferee": "Casablanca",
                    "secteur_prefere": "public",
                },
                "expected_domains": ["Économie, Gestion & Commerce"],
            },
            {
                "id": "BENCH-03",
                "note": "Profil synthétique de test : Bac+2 DUT Informatique visant cycle ingénieur Data",
                "profile": {
                    "niveau_actuel": "Bac+2",
                    "filiere": "DUT Génie Informatique",
                    "matieres_preferees": "Bases de données, Algorithmique, Statistiques",
                    "competences": "spark, python, sql, machine learning, génie logiciel",
                    "interets": "big data, cloud, intelligence artificielle",
                    "objectif_professionnel": "Ingénieur Big Data / Data Engineer",
                    "ville_preferee": "Casablanca",
                    "secteur_prefere": "indifferent",
                },
                "expected_domains": ["Informatique, IA & Data"],
            },
            {
                "id": "BENCH-04",
                "note": "Profil synthétique de test : Bac+3 Licence SMI visant Master Data Science",
                "profile": {
                    "niveau_actuel": "Bac+3",
                    "filiere": "SMI",
                    "matieres_preferees": "Machine Learning, Statistiques, Programmation",
                    "competences": "python, machine learning, spark, statistiques",
                    "interets": "data science, ia, systèmes intelligents",
                    "objectif_professionnel": "Data Scientist",
                    "ville_preferee": "Fès",
                    "secteur_prefere": "public",
                },
                "expected_domains": ["Informatique, IA & Data"],
            },
            {
                "id": "BENCH-05",
                "note": "Profil synthétique de test : Bac SVT visant Santé / Médecine",
                "profile": {
                    "niveau_actuel": "Bac",
                    "filiere": "Sciences de la Vie et de la Terre",
                    "matieres_preferees": "SVT, Chimie, Physique",
                    "competences": "biologie médicale, chimie, anatomie",
                    "interets": "médecine, santé, pharmacie",
                    "objectif_professionnel": "Médecin ou pharmacien",
                    "ville_preferee": "Marrakech",
                    "secteur_prefere": "public",
                },
                "expected_domains": ["Santé & Médecine"],
            },
        ]

        per_profile = []
        recommended_ids = set()
        for item in synthetic_profiles:
            res = self.recommend(item["profile"], top_k=k)
            recs = res["recommendations"]
            for r in recs:
                recommended_ids.add(r["id_formation"])

            expected_set = set(item["expected_domains"])
            relevant_in_top_k = sum(1 for r in recs if r["domaine"] in expected_set)
            total_relevant_eligible = int(
                self.catalogue_df[
                    (self.catalogue_df["niveau_acces"] == item["profile"]["niveau_actuel"])
                    & (self.catalogue_df["domaine"].isin(expected_set))
                    & (self.catalogue_df["statut_accreditation"] == "valide")
                ].shape[0]
            )
            p_at_k = relevant_in_top_k / max(1, len(recs))
            # Recall@K bounded by min(k, total_relevant_eligible) as standard for top-K ranking evaluation
            denom_recall = min(k, max(1, total_relevant_eligible))
            r_at_k = relevant_in_top_k / denom_recall
            per_profile.append(
                {
                    "id": item["id"],
                    "note": item["note"],
                    "top_k_returned": len(recs),
                    "relevant_in_top_k": relevant_in_top_k,
                    "precision_at_k": round(p_at_k, 4),
                    "recall_at_k_capped": round(r_at_k, 4),
                    "top_1": recs[0]["nom_formation"] if recs else None,
                    "top_1_score": recs[0]["score_compatibilite"] if recs else None,
                }
            )

        total_valid = int((self.catalogue_df["statut_accreditation"] == "valide").sum())
        verified_sources_count = int(self.catalogue_df["source_url"].notna().sum())
        summary = {
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "disclaimer": "Évaluation réalisée sur 5 profils synthétiques explicitement fictifs (aucun historique d'interactions réelles disponible).",
            "k": k,
            "mean_precision_at_k": round(sum(p["precision_at_k"] for p in per_profile) / len(per_profile), 4),
            "mean_recall_at_k_capped": round(sum(p["recall_at_k_capped"] for p in per_profile) / len(per_profile), 4),
            "catalog_coverage_pct": round(100.0 * len(recommended_ids) / max(1, total_valid), 2),
            "taux_donnees_verifiees_pct": round(100.0 * verified_sources_count / max(1, len(self.catalogue_df)), 2),
            "per_profile": per_profile,
        }
        (REPORTS_DIR / "recommendation_evaluation.json").write_text(
            json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return summary


if __name__ == "__main__":
    rec = AcademicRecommender()
    eval_res = rec.evaluate_on_benchmark(k=5)
    print(json.dumps(eval_res, indent=2, ensure_ascii=False))
