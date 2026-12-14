"""FastAPI routes for AcademicPath."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from backend.services.spark_service import get_data_service
from database import db

router = APIRouter(prefix="/api", tags=["AcademicPath API"])


class ProfileCreate(BaseModel):
    id_profil: str | None = None
    nom_complet: str | None = None
    niveau_actuel: Literal["Bac", "Bac+2", "Bac+3"] = "Bac"
    filiere: str = Field(..., min_length=1)
    moyenne_generale: float | None = Field(default=None, ge=0, le=20)
    matieres_preferees: str = ""
    competences: str = ""
    interets: str = ""
    ville_preferee: str | None = None
    region_preferee: str | None = None
    secteur_prefere: Literal["public", "prive", "indifferent"] = "indifferent"
    objectif_professionnel: str = ""
    est_demonstration: bool = False
    consentement_rgpd: bool = True


class RecommendationRequest(BaseModel):
    id_profil: str | None = None
    niveau_actuel: Literal["Bac", "Bac+2", "Bac+3"] | None = None
    filiere: str | None = None
    moyenne_generale: float | None = None
    matieres_preferees: str | None = ""
    competences: str | None = ""
    interets: str | None = ""
    ville_preferee: str | None = None
    region_preferee: str | None = None
    secteur_prefere: str | None = "indifferent"
    objectif_professionnel: str | None = ""
    top_k: int = Field(default=10, ge=1, le=50)
    include_non_verified: bool = False


class PathwayRequest(BaseModel):
    id_formation: str | None = None
    type_formation: str | None = None
    region_pref: str | None = None
    max_steps: int = Field(default=3, ge=2, le=4)


class FeedbackCreate(BaseModel):
    id_profil: str
    id_formation: str
    type_feedback: Literal["pertinente", "non_pertinente", "interesse", "candidature_envisagee"]
    commentaire: str | None = None


class FavoriteToggle(BaseModel):
    id_profil: str
    id_formation: str


class StreamEventRequest(BaseModel):
    intitule: str = Field(..., min_length=2)
    etablissement: str = Field(..., min_length=2)
    type_formation: str = "Cycle Ingénieur"
    domaine: str = "Informatique, IA & Data"
    specialite: str = "Big Data & Intelligence Artificielle"
    niveau_acces: Literal["Bac", "Bac+2", "Bac+3"] = "Bac+2"
    niveau_sortie: str = "Bac+5"
    duree: int = Field(default=3, ge=1, le=6)
    ville: str = "Rabat"
    region: str = "Rabat-Salé-Kénitra"
    secteur: Literal["public", "prive"] = "public"
    competences: str = "spark, python, machine learning, data engineering"
    debouches: str = "Data Engineer, Data Scientist"
    filiere_requise: str = "Sciences Mathématiques;Informatique;DUT;CPGE"
    statut_accreditation: str = "valide"


@router.get("/health")
def health() -> dict[str, Any]:
    svc = get_data_service()
    return {
        "status": "ok",
        "formations_count": int(len(svc.recommender.catalogue_df)),
        "etablissements_count": int(len(svc.etablissements_df)),
    }


@router.get("/profiles")
def get_all_profiles() -> list[dict[str, Any]]:
    return db.list_profiles()


@router.get("/profile/{id_profil}")
@router.get("/profiles/{id_profil}")
def get_single_profile(id_profil: str) -> dict[str, Any]:
    prof = db.get_profile(id_profil)
    if not prof:
        raise HTTPException(status_code=404, detail="Profil introuvable")
    return prof


@router.post("/profile")
def save_profile(payload: ProfileCreate) -> dict[str, Any]:
    return db.upsert_profile(payload.model_dump())


@router.get("/formations")
def get_formations(
    q: str | None = Query(default=None),
    secteur: str | None = Query(default=None),
    ville: str | None = Query(default=None),
    region: str | None = Query(default=None),
    domaine: str | None = Query(default=None),
    niveau_acces: str | None = Query(default=None),
    type_formation: str | None = Query(default=None),
    only_valid: bool = Query(default=True),
    limit: int = Query(default=60, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> dict[str, Any]:
    svc = get_data_service()
    return svc.search_formations(
        q=q,
        secteur=secteur,
        ville=ville,
        region=region,
        domaine=domaine,
        niveau_acces=niveau_acces,
        type_formation=type_formation,
        only_valid=only_valid,
        limit=limit,
        offset=offset,
    )


@router.get("/filters")
def get_filters() -> dict[str, list[str]]:
    return get_data_service().get_filter_options()


@router.post("/recommendations")
def compute_recommendations(req: RecommendationRequest) -> dict[str, Any]:
    svc = get_data_service()
    profile_dict: dict[str, Any]
    if req.id_profil:
        stored = db.get_profile(req.id_profil)
        if not stored:
            raise HTTPException(status_code=404, detail="Profil introuvable")
        profile_dict = stored
    else:
        if not req.niveau_actuel or not req.filiere:
            raise HTTPException(
                status_code=422,
                detail="Veuillez fournir id_profil ou les champs niveau_actuel et filiere.",
            )
        profile_dict = req.model_dump()

    return svc.recommender.recommend(
        profile=profile_dict,
        top_k=req.top_k,
        include_non_verified=req.include_non_verified,
    )


@router.get("/pathways")
def get_pathways_query(
    id_formation: str | None = Query(default=None),
    type_formation: str | None = Query(default=None),
    region_pref: str | None = Query(default=None),
    max_steps: int = Query(default=3, ge=2, le=4),
) -> dict[str, Any]:
    svc = get_data_service()
    if not id_formation and not type_formation:
        raise HTTPException(status_code=422, detail="Préciser id_formation ou type_formation.")
    paths = svc.recommender.build_pathways(
        start_formation_id=id_formation,
        start_type=type_formation,
        region_pref=region_pref,
        max_steps=max_steps,
    )
    return {"pathways": paths}


@router.post("/pathways")
def post_pathways(req: PathwayRequest) -> dict[str, Any]:
    svc = get_data_service()
    if not req.id_formation and not req.type_formation:
        raise HTTPException(status_code=422, detail="Préciser id_formation ou type_formation.")
    paths = svc.recommender.build_pathways(
        start_formation_id=req.id_formation,
        start_type=req.type_formation,
        region_pref=req.region_pref,
        max_steps=req.max_steps,
    )
    return {"pathways": paths}


@router.post("/feedback")
def post_feedback(payload: FeedbackCreate) -> dict[str, Any]:
    if not db.get_profile(payload.id_profil):
        raise HTTPException(status_code=404, detail="Profil introuvable")
    return db.add_feedback(payload.model_dump())


@router.get("/feedback")
def get_all_feedback(id_profil: str | None = Query(default=None)) -> list[dict[str, Any]]:
    return db.list_feedback(id_profil=id_profil)


@router.post("/favorites/toggle")
def toggle_favorite(payload: FavoriteToggle) -> dict[str, Any]:
    if not db.get_profile(payload.id_profil):
        raise HTTPException(status_code=404, detail="Profil introuvable")
    return db.toggle_favorite(payload.id_profil, payload.id_formation)


@router.get("/favorites/{id_profil}")
def get_favorites(id_profil: str) -> dict[str, Any]:
    return {"id_profil": id_profil, "favorites": db.list_favorites(id_profil)}


@router.get("/dashboard/summary")
def dashboard_summary() -> dict[str, Any]:
    return get_data_service().get_dashboard_summary()


@router.post("/admin/import")
@router.post("/admin/streaming/simulate")
def admin_stream_event(req: StreamEventRequest) -> dict[str, Any]:
    """Emit a validated formation_added event and process it via Spark Structured Streaming."""
    svc = get_data_service()
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    short_id = uuid.uuid4().hex[:6].upper()
    event = {
        "event_id": f"evt-live-{short_id}",
        "event_type": "formation_added",
        "formation_id": f"FORM-LIVE-{short_id}",
        "timestamp": now_iso,
        "source": "admin_interface",
        "payload": {
            "id_etablissement": f"ETAB-LIVE-{short_id}",
            "etablissement": req.etablissement,
            "sigle_etablissement": req.etablissement[:20],
            "intitule": req.intitule,
            "type_formation": req.type_formation,
            "domaine": req.domaine,
            "specialite": req.specialite,
            "niveau_acces": req.niveau_acces,
            "niveau_sortie": req.niveau_sortie,
            "duree": req.duree,
            "diplome_delivre": f"{req.type_formation} (Flux Validé)",
            "ville": req.ville,
            "region": req.region,
            "secteur": req.secteur,
            "statut_accreditation": req.statut_accreditation,
            "date_debut_accreditation": "2025-09-01",
            "date_fin_accreditation": "2029-08-31",
            "competences": req.competences,
            "debouches": req.debouches,
            "filiere_requise": req.filiere_requise,
            "source_url": "https://data.gov.ma/",
        },
    }
    return svc.trigger_live_stream_event(event)
