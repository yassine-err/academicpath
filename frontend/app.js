const { useState, useEffect, useRef } = React;

const API = "/api";

function PlotlyChart({ data, layout, id }) {
  const ref = useRef(null);
  useEffect(() => {
    if (!ref.current || !window.Plotly || !data) return;
    const baseLayout = {
      paper_bgcolor: "rgba(0,0,0,0)",
      plot_bgcolor: "rgba(15,23,42,0.5)",
      font: { color: "#e2e8f0", size: 12 },
      margin: { t: 40, r: 20, b: 60, l: 55 },
      ...layout,
    };
    window.Plotly.newPlot(ref.current, data, baseLayout, { responsive: true, displayModeBar: false });
    return () => {
      if (ref.current && window.Plotly) {
        window.Plotly.purge(ref.current);
      }
    };
  }, [data, layout]);
  return <div id={id} ref={ref} className="plot-box" />;
}

function App() {
  const [tab, setTab] = useState("accueil");
  const [summary, setSummary] = useState(null);
  const [profiles, setProfiles] = useState([]);
  const [selectedProfileId, setSelectedProfileId] = useState("DEMO-BAC-IA");
  const [profileForm, setProfileForm] = useState({
    nom_complet: "",
    niveau_actuel: "Bac",
    filiere: "Sciences Mathématiques",
    moyenne_generale: 15.5,
    matieres_preferees: "Mathématiques, Informatique",
    competences: "python, algorithmique, sql",
    interets: "intelligence artificielle, big data",
    ville_preferee: "Rabat",
    region_preferee: "Rabat-Salé-Kénitra",
    secteur_prefere: "indifferent",
    objectif_professionnel: "Ingénieur Data & IA",
    est_demonstration: false,
    consentement_rgpd: true,
  });
  const [recResult, setRecResult] = useState(null);
  const [recLoading, setRecLoading] = useState(false);
  const [includeNonVerified, setIncludeNonVerified] = useState(false);

  const [pathways, setPathways] = useState([]);
  const [pathwayStartType, setPathwayStartType] = useState("CPGE");
  const [pathwayTitle, setPathwayTitle] = useState("");

  const [filters, setFilters] = useState({ secteurs: [], villes: [], regions: [], domaines: [], niveaux_acces: [], types_formation: [] });
  const [catQuery, setCatQuery] = useState({ q: "", secteur: "tous", region: "toutes", domaine: "tous", niveau_acces: "tous" });
  const [catalogue, setCatalogue] = useState({ total: 0, items: [] });
  const [compareList, setCompareList] = useState([]);
  const [favorites, setFavorites] = useState([]);
  const [feedbackLog, setFeedbackLog] = useState([]);
  const [toast, setToast] = useState("");

  const [streamForm, setStreamForm] = useState({
    intitule: "Master Spécialisé Cloud & Big Data (Démo Temps Réel)",
    etablissement: "ENSIAS Rabat",
    type_formation: "Master",
    domaine: "Informatique, IA & Data",
    specialite: "Big Data & Systèmes Distribués",
    niveau_acces: "Bac+3",
    niveau_sortie: "Bac+5",
    duree: 2,
    ville: "Rabat",
    region: "Rabat-Salé-Kénitra",
    secteur: "public",
    competences: "spark, python, hadoop, machine learning",
    debouches: "Data Engineer, Architecte Big Data",
    filiere_requise: "Informatique;SMI;LST",
  });
  const [streamStatus, setStreamStatus] = useState(null);
  const [streamLoading, setStreamLoading] = useState(false);

  const notify = (msg) => {
    setToast(msg);
    setTimeout(() => setToast(""), 4000);
  };

  const loadInitial = async () => {
    const [sumRes, profRes, filtRes] = await Promise.all([
      fetch(`${API}/dashboard/summary`).then((r) => r.json()),
      fetch(`${API}/profiles`).then((r) => r.json()),
      fetch(`${API}/filters`).then((r) => r.json()),
    ]);
    setSummary(sumRes);
    setProfiles(profRes);
    setFilters(filtRes);
    if (profRes.length > 0) {
      const def = profRes.find((p) => p.id_profil === "DEMO-BAC-IA") || profRes[0];
      setSelectedProfileId(def.id_profil);
      setProfileForm({ ...def, est_demonstration: Boolean(def.est_demonstration), consentement_rgpd: Boolean(def.consentement_rgpd) });
      loadFavoritesAndFeedback(def.id_profil);
    }
  };

  const loadFavoritesAndFeedback = async (pid) => {
    if (!pid) return;
    const [favRes, fbRes] = await Promise.all([
      fetch(`${API}/favorites/${pid}`).then((r) => r.json()),
      fetch(`${API}/feedback?id_profil=${encodeURIComponent(pid)}`).then((r) => r.json()),
    ]);
    setFavorites(favRes.favorites || []);
    setFeedbackLog(fbRes || []);
  };

  const loadCatalogue = async (params = catQuery) => {
    const qs = new URLSearchParams({
      q: params.q || "",
      secteur: params.secteur,
      region: params.region,
      domaine: params.domaine,
      niveau_acces: params.niveau_acces,
      limit: "60",
    });
    const res = await fetch(`${API}/formations?${qs.toString()}`).then((r) => r.json());
    setCatalogue(res);
  };

  useEffect(() => {
    loadInitial();
    loadCatalogue();
    fetchPathwaysByType("CPGE");
  }, []);

  const handleSelectProfile = (pid) => {
    setSelectedProfileId(pid);
    if (pid === "__NEW__") {
      setProfileForm({
        id_profil: "",
        nom_complet: "",
        niveau_actuel: "Bac",
        filiere: "Sciences Mathématiques",
        moyenne_generale: 15.0,
        matieres_preferees: "Mathématiques, Informatique",
        competences: "python, sql",
        interets: "data science, ia",
        ville_preferee: "",
        region_preferee: "",
        secteur_prefere: "indifferent",
        objectif_professionnel: "",
        est_demonstration: false,
        consentement_rgpd: true,
      });
      setFavorites([]);
      setFeedbackLog([]);
      return;
    }
    const found = profiles.find((p) => p.id_profil === pid);
    if (found) {
      setProfileForm({ ...found, est_demonstration: Boolean(found.est_demonstration), consentement_rgpd: Boolean(found.consentement_rgpd) });
      loadFavoritesAndFeedback(found.id_profil);
    }
  };

  const handleSaveAndRecommend = async (e) => {
    if (e) e.preventDefault();
    setRecLoading(true);
    try {
      let activePid = selectedProfileId;
      if (selectedProfileId === "__NEW__" || !selectedProfileId) {
        const saved = await fetch(`${API}/profile`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(profileForm),
        }).then((r) => r.json());
        activePid = saved.id_profil;
        const profRes = await fetch(`${API}/profiles`).then((r) => r.json());
        setProfiles(profRes);
        setSelectedProfileId(activePid);
        notify(`Profil ${saved.id_profil} enregistré.`);
      } else {
        await fetch(`${API}/profile`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ ...profileForm, id_profil: activePid }),
        });
      }

      const rec = await fetch(`${API}/recommendations`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ...profileForm, id_profil: null, top_k: 12, include_non_verified: includeNonVerified }),
      }).then((r) => r.json());
      setRecResult(rec);
    } finally {
      setRecLoading(false);
    }
  };

  const fetchPathwaysForFormation = async (rec) => {
    const res = await fetch(`${API}/pathways`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ id_formation: rec.id_formation, region_pref: profileForm.region_preferee || null, max_steps: 3 }),
    }).then((r) => r.json());
    setPathways(res.pathways || []);
    setPathwayTitle(`Parcours à partir de : ${rec.nom_formation} (${rec.etablissement})`);
    setTab("parcours");
  };

  const fetchPathwaysByType = async (t) => {
    setPathwayStartType(t);
    const res = await fetch(`${API}/pathways?type_formation=${encodeURIComponent(t)}&max_steps=3`).then((r) => r.json());
    setPathways(res.pathways || []);
    setPathwayTitle(`Parcours types depuis : ${t}`);
  };

  const sendFeedback = async (id_formation, type_feedback) => {
    const pid = selectedProfileId && selectedProfileId !== "__NEW__" ? selectedProfileId : "DEMO-BAC-IA";
    await fetch(`${API}/feedback`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ id_profil: pid, id_formation, type_feedback }),
    });
    loadFavoritesAndFeedback(pid);
    notify(`Feedback "${type_feedback}" enregistré pour ${id_formation}`);
  };

  const toggleFav = async (id_formation) => {
    const pid = selectedProfileId && selectedProfileId !== "__NEW__" ? selectedProfileId : "DEMO-BAC-IA";
    const res = await fetch(`${API}/favorites/toggle`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ id_profil: pid, id_formation }),
    }).then((r) => r.json());
    loadFavoritesAndFeedback(pid);
    notify(res.status === "added" ? "Ajouté aux favoris" : "Retiré des favoris");
  };

  const toggleCompare = (item) => {
    const exists = compareList.find((c) => c.id_formation === item.id_formation);
    if (exists) {
      setCompareList(compareList.filter((c) => c.id_formation !== item.id_formation));
    } else if (compareList.length < 3) {
      setCompareList([...compareList, item]);
      notify(`${item.nom_formation} ajouté au comparateur (${compareList.length + 1}/3).`);
    } else {
      notify("Maximum 3 formations dans le comparateur.");
    }
  };

  const handleSimulateStream = async (e) => {
    e.preventDefault();
    setStreamLoading(true);
    try {
      const res = await fetch(`${API}/admin/streaming/simulate`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(streamForm),
      }).then((r) => r.json());
      setStreamStatus(res);
      await loadInitial();
      await loadCatalogue();
      notify("Événement ingéré via Spark Structured Streaming et fusionné dans Gold !");
    } finally {
      setStreamLoading(false);
    }
  };

  const totals = summary?.live_totals || {};

  return (
    <div>
      <header className="topbar">
        <div className="brand">
          <div className="brand-logo">AP</div>
          <div>
            <h1>AcademicPath Maroc</h1>
            <small>Spark · Structured Streaming · Spark SQL · MLlib K-Means · Recommandation</small>
          </div>
        </div>
        <nav className="nav-tabs">
          {[
            ["accueil", "Accueil"],
            ["orientation", "Profil & Recommandations"],
            ["parcours", "Parcours (Passerelles)"],
            ["catalogue", `Catalogue & Comparateur (${compareList.length})`],
            ["dashboard", "Dashboard Décisionnel"],
            ["admin", "Admin & Streaming"],
          ].map(([key, label]) => (
            <button key={key} className={`nav-btn ${tab === key ? "active" : ""}`} onClick={() => setTab(key)}>
              {label}
            </button>
          ))}
        </nav>
      </header>

      <main className="container">
        {toast && <div className="banner banner-info">{toast}</div>}

        {/* ==================== ACCUEIL ==================== */}
        {tab === "accueil" && (
          <div>
            <div className="banner">
              <strong>Transparence & Limites du MVP :</strong> Le catalogue exploite les jeux de données officiels
              de <code>data.gov.ma</code> (universités publiques 2024-2025, CPGE public/privé juillet 2026, BTS public
              juillet 2026, formation des cadres) enrichis d'un référentiel institutionnel vérifié pour le supérieur privé.
              Les frais annuels non publiés officiellement sont marqués <code>Non renseigné</code> sans estimation, et
              le flux temps réel est simulé par dépôt progressif de fichiers JSON traités par Spark Structured Streaming.
            </div>

            <div className="grid-4" style={{ marginBottom: "1.25rem" }}>
              <div className="kpi-card">
                <div className="kpi-label">Établissements Gold</div>
                <div className="kpi-value">{totals.etablissements ?? "—"}</div>
                <div className="kpi-sub">
                  {totals.etablissements_public ?? 0} publics · {totals.etablissements_prive ?? 0} privés ·{" "}
                  {totals.instituts_recherche ?? 0} instituts recherche
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">Formations Catalogue</div>
                <div className="kpi-value">{totals.formations ?? "—"}</div>
                <div className="kpi-sub">{totals.formations_valides ?? 0} accréditées valides</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">Clusters MLlib K-Means</div>
                <div className="kpi-value">{summary?.kmeans?.best_k ?? "—"}</div>
                <div className="kpi-sub">Silhouette = {summary?.kmeans?.best_silhouette ?? "—"}</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">Passerelles & Sources</div>
                <div className="kpi-value">{totals.passerelles ?? "—"}</div>
                <div className="kpi-sub">{totals.sources ?? 0} sources officielles tracées</div>
              </div>
            </div>

            <div className="grid-2">
              <div className="card">
                <h2>Architecture Big Data implémentée</h2>
                <p style={{ color: "var(--muted)" }}>
                  Pipeline médaillon complet exécuté sous Apache Spark 4.2 / PySpark :
                </p>
                <div className="step-box">
                  <strong>1. Collecte & Bronze (Parquet) :</strong> Téléchargement contrôlé via l'API CKAN de{" "}
                  <code>data.gov.ma</code>, conservation des URLs et empreintes SHA-256.
                </div>
                <div className="step-box">
                  <strong>2. Silver & Qualité (Spark SQL) :</strong> Normalisation des villes/régions, fusion des lycées
                  CPGE/BTS, déduplication et exclusion auditée des 6 387 lignes scolaires <code>prive_menps</code>.
                </div>
                <div className="step-box">
                  <strong>3. Gold & Structured Streaming :</strong> Schéma relationnel unifié + surveillance de{" "}
                  <code>streaming/incoming/</code> avec quarantaine des événements invalides.
                </div>
                <div className="step-box">
                  <strong>4. MLlib & Recommandation :</strong> Vectorisation TF-IDF + One-Hot, clustering K-Means et
                  scoring content-based explicable avec filtrage d'accréditation et passerelles officielles.
                </div>
                <button className="btn" onClick={() => setTab("orientation")}>
                  Démarrer mon orientation →
                </button>
              </div>

              <div className="card">
                <h2>Profils de démonstration prêts à tester</h2>
                <p style={{ color: "var(--muted)" }}>
                  Conformément aux règles de confidentialité, les profils préchargés sont explicitement marqués comme
                  profils de démonstration :
                </p>
                {profiles.map((p) => (
                  <div key={p.id_profil} className="step-box">
                    <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                      <strong>{p.nom_complet || p.id_profil}</strong>
                      <span className="badge badge-valid">{p.niveau_actuel}</span>
                    </div>
                    <div style={{ fontSize: "0.84rem", color: "var(--muted)", marginTop: "0.25rem" }}>
                      Filière : {p.filiere} · Objectif : {p.objectif_professionnel}
                    </div>
                    <button
                      className="btn btn-sm btn-secondary"
                      style={{ marginTop: "0.5rem" }}
                      onClick={() => {
                        handleSelectProfile(p.id_profil);
                        setTab("orientation");
                      }}
                    >
                      Charger ce profil
                    </button>
                  </div>
                ))}
              </div>
            </div>
          </div>
        )}

        {/* ==================== ORIENTATION ==================== */}
        {tab === "orientation" && (
          <div className="grid-2" style={{ gridTemplateColumns: "minmax(320px, 420px) 1fr" }}>
            <div className="card">
              <h2>Profil Étudiant</h2>
              <div className="form-group">
                <label>Profil actif / Démo</label>
                <select value={selectedProfileId} onChange={(e) => handleSelectProfile(e.target.value)}>
                  {profiles.map((p) => (
                    <option key={p.id_profil} value={p.id_profil}>
                      {p.nom_complet || p.id_profil} ({p.niveau_actuel})
                    </option>
                  ))}
                  <option value="__NEW__">+ Créer un nouveau profil étudiant</option>
                </select>
              </div>

              <form onSubmit={handleSaveAndRecommend}>
                <div className="form-group">
                  <label>Nom / Libellé du profil</label>
                  <input
                    value={profileForm.nom_complet || ""}
                    onChange={(e) => setProfileForm({ ...profileForm, nom_complet: e.target.value })}
                    placeholder="Ex: Amine K. (Démo)"
                  />
                </div>
                <div className="grid-2" style={{ gridTemplateColumns: "1fr 1fr", gap: "0.6rem" }}>
                  <div className="form-group">
                    <label>Niveau actuel</label>
                    <select
                      value={profileForm.niveau_actuel}
                      onChange={(e) => setProfileForm({ ...profileForm, niveau_actuel: e.target.value })}
                    >
                      <option value="Bac">Bac</option>
                      <option value="Bac+2">Bac+2</option>
                      <option value="Bac+3">Bac+3</option>
                    </select>
                  </div>
                  <div className="form-group">
                    <label>Secteur préféré</label>
                    <select
                      value={profileForm.secteur_prefere || "indifferent"}
                      onChange={(e) => setProfileForm({ ...profileForm, secteur_prefere: e.target.value })}
                    >
                      <option value="indifferent">Indifférent</option>
                      <option value="public">Public</option>
                      <option value="prive">Privé</option>
                    </select>
                  </div>
                </div>
                <div className="form-group">
                  <label>Filière / Diplôme actuel</label>
                  <input
                    required
                    value={profileForm.filiere || ""}
                    onChange={(e) => setProfileForm({ ...profileForm, filiere: e.target.value })}
                    placeholder="Ex: Sciences Mathématiques, DUT Informatique, SMI..."
                  />
                </div>
                <div className="form-group">
                  <label>Matières préférées</label>
                  <input
                    value={profileForm.matieres_preferees || ""}
                    onChange={(e) => setProfileForm({ ...profileForm, matieres_preferees: e.target.value })}
                  />
                </div>
                <div className="form-group">
                  <label>Compétences (mots-clés)</label>
                  <input
                    value={profileForm.competences || ""}
                    onChange={(e) => setProfileForm({ ...profileForm, competences: e.target.value })}
                    placeholder="Ex: python, spark, sql, finance, biologie"
                  />
                </div>
                <div className="form-group">
                  <label>Intérêts académiques</label>
                  <input
                    value={profileForm.interets || ""}
                    onChange={(e) => setProfileForm({ ...profileForm, interets: e.target.value })}
                    placeholder="Ex: intelligence artificielle, big data, audit"
                  />
                </div>
                <div className="form-group">
                  <label>Objectif professionnel</label>
                  <input
                    value={profileForm.objectif_professionnel || ""}
                    onChange={(e) => setProfileForm({ ...profileForm, objectif_professionnel: e.target.value })}
                    placeholder="Ex: Data Scientist, Ingénieur logiciel..."
                  />
                </div>
                <div className="grid-2" style={{ gridTemplateColumns: "1fr 1fr", gap: "0.6rem" }}>
                  <div className="form-group">
                    <label>Ville souhaitée</label>
                    <input
                      value={profileForm.ville_preferee || ""}
                      onChange={(e) => setProfileForm({ ...profileForm, ville_preferee: e.target.value })}
                      placeholder="Ex: Rabat, Casablanca..."
                    />
                  </div>
                  <div className="form-group">
                    <label>Région souhaitée</label>
                    <select
                      value={profileForm.region_preferee || ""}
                      onChange={(e) => setProfileForm({ ...profileForm, region_preferee: e.target.value })}
                    >
                      <option value="">Toutes régions</option>
                      {filters.regions.map((r) => (
                        <option key={r} value={r}>{r}</option>
                      ))}
                    </select>
                  </div>
                </div>
                <label style={{ display: "flex", alignItems: "center", gap: "0.5rem", fontSize: "0.8rem", marginBottom: "0.8rem", color: "var(--muted)" }}>
                  <input
                    type="checkbox"
                    style={{ width: "auto" }}
                    checked={Boolean(profileForm.consentement_rgpd)}
                    onChange={(e) => setProfileForm({ ...profileForm, consentement_rgpd: e.target.checked })}
                  />
                  Consentement : j'accepte l'enregistrement local de ce profil à des fins d'orientation.
                </label>

                <button type="submit" className="btn" style={{ width: "100%" }} disabled={recLoading}>
                  {recLoading ? "Calcul Spark/ML en cours..." : "Calculer les recommandations expliquées"}
                </button>
              </form>

              {favorites.length > 0 && (
                <div style={{ marginTop: "1rem", fontSize: "0.82rem", color: "var(--muted)" }}>
                  <strong>Favoris enregistrés ({favorites.length}) :</strong> {favorites.join(", ")}
                </div>
              )}
            </div>

            <div>
              {!recResult ? (
                <div className="card">
                  <h3>Résultats de recommandation</h3>
                  <p style={{ color: "var(--muted)" }}>
                    Ajustez ou validez le profil étudiant à gauche puis cliquez sur{" "}
                    <strong>Calculer les recommandations expliquées</strong> pour obtenir le classement pondéré, les
                    justifications, les prérequis et les sources officielles.
                  </p>
                </div>
              ) : (
                <div>
                  <div className="card" style={{ marginBottom: "1rem" }}>
                    <div style={{ display: "flex", justifyContent: "space-between", flexWrap: "wrap", gap: "0.5rem" }}>
                      <div>
                        <strong>{recResult.total_eligible} formations éligibles</strong> trouvées sur le catalogue Gold
                      </div>
                      <div style={{ fontSize: "0.82rem", color: "var(--muted)" }}>
                        Exclusions : {recResult.excluded_counts.niveau_incompatible} niveau incompatible ·{" "}
                        {recResult.excluded_counts.prerequis_incompatibles} prérequis ·{" "}
                        {recResult.excluded_counts.accreditation_invalide} accréditation non valide
                      </div>
                    </div>
                  </div>

                  {recResult.recommendations.map((rec, idx) => (
                    <div key={rec.id_formation} className="rec-card">
                      <div className="rec-header">
                        <div>
                          <div style={{ marginBottom: "0.35rem" }}>
                            <span className={`badge ${rec.secteur === "public" ? "badge-public" : "badge-prive"}`}>
                              {rec.secteur === "public" ? "Public" : "Privé"} ({rec.statut_autorisation})
                            </span>
                            <span className="badge badge-valid">Accréditation : {rec.statut_accreditation}</span>
                            {rec.cluster_label && <span className="badge badge-warn">{rec.cluster_label}</span>}
                          </div>
                          <h3 style={{ margin: "0.2rem 0" }}>
                            #{idx + 1} · {rec.nom_formation}
                          </h3>
                          <div style={{ fontSize: "0.88rem", color: "var(--muted)" }}>
                            <strong>{rec.etablissement}</strong> · {rec.ville} ({rec.region}) · Entrée{" "}
                            {rec.niveau_acces} → Sortie {rec.niveau_sortie} ({rec.duree} ans)
                          </div>
                        </div>
                        <div className="score-pill">{rec.score_compatibilite}% match</div>
                      </div>

                      <div className="breakdown-grid">
                        {[
                          ["Compétences (30%)", rec.score_breakdown.competences],
                          ["Intérêts (25%)", rec.score_breakdown.interets],
                          ["Niveau/Filière (20%)", rec.score_breakdown.niveau_filiere],
                          ["Objectifs (15%)", rec.score_breakdown.objectifs],
                          ["Préférences (10%)", rec.score_breakdown.preferences],
                        ].map(([lbl, val]) => (
                          <div key={lbl}>
                            <div style={{ fontSize: "0.73rem", color: "var(--muted)" }}>
                              {lbl} : <strong>{val}%</strong>
                            </div>
                            <div className="mini-bar-bg">
                              <div className="mini-bar-fill" style={{ width: `${val}%` }} />
                            </div>
                          </div>
                        ))}
                      </div>

                      <div style={{ fontSize: "0.85rem", marginTop: "0.4rem" }}>
                        <strong>Pourquoi cette recommandation :</strong> {rec.raisons.join(" · ")}
                      </div>
                      <div style={{ fontSize: "0.82rem", color: "var(--muted)", marginTop: "0.25rem" }}>
                        <strong>Prérequis :</strong> {rec.filiere_requise} ({rec.concours}) ·{" "}
                        <strong>Frais :</strong>{" "}
                        {rec.frais_annuels_mad ? `${rec.frais_annuels_mad} MAD` : "Non renseigné (source officielle)"} ·{" "}
                        <a href={rec.source_url} target="_blank" rel="noreferrer">
                          Source vérifiée
                        </a>
                      </div>

                      <div className="actions-row">
                        <button className="btn btn-sm" onClick={() => fetchPathwaysForFormation(rec)}>
                          Voir parcours (Passerelles)
                        </button>
                        <button className="btn btn-sm btn-secondary" onClick={() => toggleCompare(rec)}>
                          {compareList.some((c) => c.id_formation === rec.id_formation) ? "Retirer comparateur" : "+ Comparer"}
                        </button>
                        <button className="btn btn-sm btn-secondary" onClick={() => toggleFav(rec.id_formation)}>
                          {favorites.includes(rec.id_formation) ? "★ Favori" : "☆ Favori"}
                        </button>
                        <button className="btn btn-sm btn-accent" onClick={() => sendFeedback(rec.id_formation, "pertinente")}>
                          Pertinente
                        </button>
                        <button className="btn btn-sm btn-secondary" onClick={() => sendFeedback(rec.id_formation, "interesse")}>
                          Intéressé
                        </button>
                        <button className="btn btn-sm btn-secondary" onClick={() => sendFeedback(rec.id_formation, "non_pertinente")}>
                          Non pertinente
                        </button>
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </div>
          </div>
        )}

        {/* ==================== PARCOURS ==================== */}
        {tab === "parcours" && (
          <div>
            <div className="card" style={{ marginBottom: "1rem" }}>
              <h2>Constructeur de Parcours Multi-Étapes (Passerelles)</h2>
              <p style={{ color: "var(--muted)", fontSize: "0.9rem" }}>
                Les transitions sont extraites du graphe Gold <code>passerelle</code>. Les passerelles réglementées sont
                marquées <span className="badge badge-valid">officiel</span> et les transitions soumises à convention
                d'établissement sont signalées <span className="badge badge-warn">piste_a_verifier</span>.
              </p>
              <div style={{ display: "flex", flexWrap: "wrap", gap: "0.5rem" }}>
                {["CPGE", "DUT", "BTS", "Licence Sciences et Techniques", "Licence Fondamentale", "Licence Professionnelle"].map((t) => (
                  <button
                    key={t}
                    className={`btn btn-sm ${pathwayStartType === t ? "" : "btn-secondary"}`}
                    onClick={() => fetchPathwaysByType(t)}
                  >
                    Depuis {t}
                  </button>
                ))}
              </div>
            </div>

            <h3>{pathwayTitle}</h3>
            {pathways.length === 0 ? (
              <div className="card">Aucune passerelle enregistrée pour ce type de formation de départ.</div>
            ) : (
              pathways.map((pw, i) => (
                <div key={i} className="card" style={{ marginBottom: "1rem" }}>
                  <h3 style={{ color: "var(--primary)" }}>{pw.parcours_titre}</h3>
                  {pw.steps.map((st) => (
                    <div key={st.step} className="step-box">
                      <div style={{ display: "flex", justifyContent: "space-between", flexWrap: "wrap" }}>
                        <strong>
                          Étape {st.step} : {st.type_formation} {st.niveau_sortie ? `(${st.niveau_sortie})` : ""}
                        </strong>
                        {st.statut_verification && (
                          <span className={`badge ${st.statut_verification === "officiel" ? "badge-valid" : "badge-warn"}`}>
                            {st.statut_verification}
                          </span>
                        )}
                      </div>
                      {st.intitule && <div style={{ fontSize: "0.86rem" }}>{st.intitule}</div>}
                      {st.transition_conditions && (
                        <div style={{ fontSize: "0.85rem", color: "var(--muted)", marginTop: "0.25rem" }}>
                          <strong>Conditions de transition :</strong> {st.transition_conditions}
                        </div>
                      )}
                      {st.exemples_formations && st.exemples_formations.length > 0 && (
                        <div style={{ fontSize: "0.82rem", marginTop: "0.4rem" }}>
                          <strong>Exemples d'établissements d'accueil :</strong>{" "}
                          {st.exemples_formations.map((ex) => `${ex.etablissement} (${ex.ville})`).join(" · ")}
                        </div>
                      )}
                    </div>
                  ))}
                </div>
              ))
            )}
          </div>
        )}

        {/* ==================== CATALOGUE & COMPARATEUR ==================== */}
        {tab === "catalogue" && (
          <div>
            {compareList.length > 0 && (
              <div className="card" style={{ marginBottom: "1.25rem" }}>
                <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                  <h3>Comparateur d'établissements & formations ({compareList.length}/3)</h3>
                  <button className="btn btn-sm btn-secondary" onClick={() => setCompareList([])}>
                    Vider
                  </button>
                </div>
                <div className="table-wrap">
                  <table>
                    <thead>
                      <tr>
                        <th>Critère</th>
                        {compareList.map((c) => (
                          <th key={c.id_formation}>{c.nom_formation}</th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {[
                        ["Établissement", (c) => c.etablissement],
                        ["Secteur & Statut", (c) => `${c.secteur} (${c.statut_autorisation})`],
                        ["Ville / Région", (c) => `${c.ville} (${c.region})`],
                        ["Diplôme & Durée", (c) => `${c.diplome_delivre} · ${c.duree} ans`],
                        ["Entrée → Sortie", (c) => `${c.niveau_acces} → ${c.niveau_sortie}`],
                        ["Concours / Admission", (c) => c.concours],
                        ["Accréditation", (c) => `${c.statut_accreditation} (fin ${c.date_fin_accreditation || "N/A"})`],
                        ["Frais annuels", (c) => (c.frais_annuels_mad ? `${c.frais_annuels_mad} MAD` : "Non renseigné")],
                      ].map(([label, fn]) => (
                        <tr key={label}>
                          <td><strong>{label}</strong></td>
                          {compareList.map((c) => (
                            <td key={c.id_formation}>{fn(c)}</td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}

            <div className="card" style={{ marginBottom: "1rem" }}>
              <h2>Catalogue National Filtrable ({catalogue.total} résultats)</h2>
              <div className="grid-4">
                <input
                  placeholder="Mot-clé (IA, Rabat, ENSA, finance...)"
                  value={catQuery.q}
                  onChange={(e) => {
                    const next = { ...catQuery, q: e.target.value };
                    setCatQuery(next);
                    loadCatalogue(next);
                  }}
                />
                <select
                  value={catQuery.secteur}
                  onChange={(e) => {
                    const next = { ...catQuery, secteur: e.target.value };
                    setCatQuery(next);
                    loadCatalogue(next);
                  }}
                >
                  <option value="tous">Tous secteurs (Public & Privé)</option>
                  {filters.secteurs.map((s) => <option key={s} value={s}>{s}</option>)}
                </select>
                <select
                  value={catQuery.domaine}
                  onChange={(e) => {
                    const next = { ...catQuery, domaine: e.target.value };
                    setCatQuery(next);
                    loadCatalogue(next);
                  }}
                >
                  <option value="tous">Tous domaines</option>
                  {filters.domaines.map((d) => <option key={d} value={d}>{d}</option>)}
                </select>
                <select
                  value={catQuery.niveau_acces}
                  onChange={(e) => {
                    const next = { ...catQuery, niveau_acces: e.target.value };
                    setCatQuery(next);
                    loadCatalogue(next);
                  }}
                >
                  <option value="tous">Tous niveaux d'accès</option>
                  {filters.niveaux_acces.map((n) => <option key={n} value={n}>{n}</option>)}
                </select>
              </div>
            </div>

            <div className="card table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Formation</th>
                    <th>Établissement</th>
                    <th>Ville / Région</th>
                    <th>Secteur</th>
                    <th>Niveau</th>
                    <th>Accréditation</th>
                    <th>Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {catalogue.items.map((item) => (
                    <tr key={item.id_formation}>
                      <td>
                        <strong>{item.nom_formation}</strong>
                        <div style={{ fontSize: "0.76rem", color: "var(--muted)" }}>{item.domaine}</div>
                      </td>
                      <td>{item.etablissement}</td>
                      <td>{item.ville} <span style={{ color: "var(--muted)" }}>({item.region})</span></td>
                      <td>
                        <span className={`badge ${item.secteur === "public" ? "badge-public" : "badge-prive"}`}>
                          {item.secteur}
                        </span>
                      </td>
                      <td>{item.niveau_acces} → {item.niveau_sortie}</td>
                      <td><span className="badge badge-valid">{item.statut_accreditation}</span></td>
                      <td>
                        <button className="btn btn-sm btn-secondary" onClick={() => toggleCompare(item)}>
                          + Comparer
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}

        {/* ==================== DASHBOARD DÉCISIONNEL ==================== */}
        {tab === "dashboard" && summary && (
          <div>
            <div className="grid-2" style={{ marginBottom: "1.25rem" }}>
              <div className="card">
                <h3>Établissements par Région & Secteur (Spark SQL)</h3>
                <PlotlyChart
                  id="plot-region"
                  data={(() => {
                    const rows = summary.live_par_region_etablissements || [];
                    const regions = [...new Set(rows.map((r) => r.region))];
                    const pub = regions.map((reg) => rows.find((r) => r.region === reg && r.secteur === "public")?.nb_etablissements || 0);
                    const priv = regions.map((reg) => rows.find((r) => r.region === reg && r.secteur === "prive")?.nb_etablissements || 0);
                    return [
                      { x: regions, y: pub, name: "Public", type: "bar", marker: { color: "#38bdf8" } },
                      { x: regions, y: priv, name: "Privé", type: "bar", marker: { color: "#c084fc" } },
                    ];
                  })()}
                  layout={{ barmode: "stack", xaxis: { tickangle: -28 } }}
                />
              </div>

              <div className="card">
                <h3>Répartition des Formations par Domaine</h3>
                <PlotlyChart
                  id="plot-domaine"
                  data={[
                    {
                      y: (summary.live_par_domaine || []).map((d) => d.domaine),
                      x: (summary.live_par_domaine || []).map((d) => d.nb_formations),
                      type: "bar",
                      orientation: "h",
                      marker: { color: "#10b981" },
                    },
                  ]}
                  layout={{ margin: { l: 190, r: 20, t: 25, b: 40 } }}
                />
              </div>
            </div>

            <div className="grid-2" style={{ marginBottom: "1.25rem" }}>
              <div className="card">
                <h3>K-Means MLlib : Silhouette Score selon k</h3>
                <PlotlyChart
                  id="plot-silhouette"
                  data={[
                    {
                      x: (summary.kmeans?.k_evaluations || []).map((e) => `k=${e.k}`),
                      y: (summary.kmeans?.k_evaluations || []).map((e) => e.silhouette),
                      type: "scatter",
                      mode: "lines+markers",
                      line: { color: "#f59e0b", width: 3 },
                      marker: { size: 9 },
                    },
                  ]}
                  layout={{ yaxis: { title: "Score Silhouette" } }}
                />
              </div>

              <div className="card">
                <h3>Taille des {summary.kmeans?.best_k} Clusters K-Means</h3>
                <PlotlyChart
                  id="plot-clusters"
                  data={[
                    {
                      labels: (summary.kmeans?.clusters || []).map((c) => c.cluster_label),
                      values: (summary.kmeans?.clusters || []).map((c) => c.size),
                      type: "pie",
                      hole: 0.42,
                    },
                  ]}
                  layout={{ showlegend: true, legend: { font: { size: 10 } } }}
                />
              </div>
            </div>

            <div className="grid-2">
              <div className="card">
                <h3>Qualité des Données (Bronze → Silver)</h3>
                <p style={{ fontSize: "0.85rem", color: "var(--muted)" }}>
                  Audit <code>prive_menps</code> : {summary.data_quality?.prive_menps_audit?.total_rows} lignes scolaires
                  auditées et exclues du supérieur.
                </p>
                <ul style={{ fontSize: "0.85rem", paddingLeft: "1.2rem" }}>
                  {(summary.data_quality?.cleaning_actions || []).map((a, i) => (
                    <li key={i} style={{ marginBottom: "0.35rem" }}>{a}</li>
                  ))}
                </ul>
              </div>

              <div className="card">
                <h3>Évaluation du Moteur de Recommandation</h3>
                <div className="banner" style={{ marginBottom: "0.75rem" }}>
                  {summary.evaluation?.disclaimer}
                </div>
                <div className="grid-2" style={{ gridTemplateColumns: "1fr 1fr", gap: "0.6rem", marginBottom: "0.75rem" }}>
                  <div className="kpi-card">
                    <div className="kpi-label">Precision@5 (Synthétique)</div>
                    <div className="kpi-value">{summary.evaluation?.mean_precision_at_k}</div>
                  </div>
                  <div className="kpi-card">
                    <div className="kpi-label">Données Vérifiées</div>
                    <div className="kpi-value">{summary.evaluation?.taux_donnees_verifiees_pct}%</div>
                  </div>
                </div>
                <div className="table-wrap">
                  <table>
                    <thead>
                      <tr>
                        <th>Profil test</th>
                        <th>Top-1</th>
                        <th>Score</th>
                        <th>P@5</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(summary.evaluation?.per_profile || []).map((p) => (
                        <tr key={p.id}>
                          <td>{p.id}</td>
                          <td>{p.top_1}</td>
                          <td>{p.top_1_score}%</td>
                          <td>{p.precision_at_k}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            </div>
          </div>
        )}

        {/* ==================== ADMIN & STREAMING ==================== */}
        {tab === "admin" && summary && (
          <div>
            <div className="grid-2" style={{ marginBottom: "1.25rem" }}>
              <div className="card">
                <h2>Simulation Temps Réel (Spark Structured Streaming)</h2>
                <p style={{ fontSize: "0.85rem", color: "var(--muted)" }}>
                  Dépose un fichier JSON dans <code>streaming/incoming/</code> et déclenche le micro-batch Spark
                  Structured Streaming avec checkpointing et mise à jour du catalogue Gold.
                </p>
                <form onSubmit={handleSimulateStream}>
                  <div className="form-group">
                    <label>Intitulé de la formation entrante</label>
                    <input
                      required
                      value={streamForm.intitule}
                      onChange={(e) => setStreamForm({ ...streamForm, intitule: e.target.value })}
                    />
                  </div>
                  <div className="grid-2" style={{ gridTemplateColumns: "1fr 1fr", gap: "0.6rem" }}>
                    <div className="form-group">
                      <label>Établissement</label>
                      <input
                        required
                        value={streamForm.etablissement}
                        onChange={(e) => setStreamForm({ ...streamForm, etablissement: e.target.value })}
                      />
                    </div>
                    <div className="form-group">
                      <label>Ville</label>
                      <input
                        value={streamForm.ville}
                        onChange={(e) => setStreamForm({ ...streamForm, ville: e.target.value })}
                      />
                    </div>
                  </div>
                  <div className="grid-3" style={{ gap: "0.6rem" }}>
                    <div className="form-group">
                      <label>Type</label>
                      <input
                        value={streamForm.type_formation}
                        onChange={(e) => setStreamForm({ ...streamForm, type_formation: e.target.value })}
                      />
                    </div>
                    <div className="form-group">
                      <label>Niveau accès</label>
                      <select
                        value={streamForm.niveau_acces}
                        onChange={(e) => setStreamForm({ ...streamForm, niveau_acces: e.target.value })}
                      >
                        <option value="Bac">Bac</option>
                        <option value="Bac+2">Bac+2</option>
                        <option value="Bac+3">Bac+3</option>
                      </select>
                    </div>
                    <div className="form-group">
                      <label>Secteur</label>
                      <select
                        value={streamForm.secteur}
                        onChange={(e) => setStreamForm({ ...streamForm, secteur: e.target.value })}
                      >
                        <option value="public">Public</option>
                        <option value="prive">Privé</option>
                      </select>
                    </div>
                  </div>
                  <button type="submit" className="btn" disabled={streamLoading}>
                    {streamLoading ? "Exécution Spark Structured Streaming..." : "Émettre événement JSON & Ingérer"}
                  </button>
                </form>
                {streamStatus && (
                  <div className="banner banner-info" style={{ marginTop: "0.85rem" }}>
                    Fichier déposé : <code>{streamStatus.emitted_file}</code> · Événements valides :{" "}
                    <strong>{streamStatus.stream_summary.valid_events_total}</strong> · Quarantaine :{" "}
                    <strong>{streamStatus.stream_summary.quarantine_events_total}</strong>
                  </div>
                )}
              </div>

              <div className="card">
                <h3>Journal Structured Streaming</h3>
                <div style={{ marginBottom: "0.75rem" }}>
                  <span className="badge badge-valid">Valides : {summary.streaming?.valid_count ?? 0}</span>
                  <span className="badge badge-danger">Quarantaine : {summary.streaming?.quarantine_count ?? 0}</span>
                </div>
                <div className="table-wrap">
                  <table>
                    <thead>
                      <tr>
                        <th>Event ID</th>
                        <th>Type</th>
                        <th>Formation</th>
                        <th>Traité le</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(summary.streaming?.recent_valid || []).map((ev) => (
                        <tr key={ev.event_id}>
                          <td><code>{ev.event_id}</code></td>
                          <td>{ev.event_type}</td>
                          <td>{ev.formation_id}</td>
                          <td>{ev.processed_at}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                {(summary.streaming?.recent_quarantine || []).length > 0 && (
                  <div style={{ marginTop: "0.85rem" }}>
                    <strong style={{ fontSize: "0.85rem", color: "#fca5a5" }}>Événements rejetés (Quarantaine) :</strong>
                    {(summary.streaming?.recent_quarantine || []).map((q) => (
                      <div key={q.event_id} style={{ fontSize: "0.8rem", color: "var(--muted)" }}>
                        <code>{q.event_id}</code> ({q.event_type}) → {q.error_reason}
                      </div>
                    ))}
                  </div>
                )}
              </div>
            </div>

            <div className="card table-wrap">
              <h3>Inventaire & Traçabilité des Sources Officielles (data.gov.ma)</h3>
              <table>
                <thead>
                  <tr>
                    <th>ID Source</th>
                    <th>Titre</th>
                    <th>Organisme</th>
                    <th>Licence</th>
                    <th>Fichier local</th>
                    <th>Fiche portail</th>
                  </tr>
                </thead>
                <tbody>
                  {(summary.sources_inventory || []).map((s) => (
                    <tr key={s.id_source}>
                      <td><code>{s.id_source}</code></td>
                      <td>{s.titre}</td>
                      <td>{s.organisme}</td>
                      <td>{s.licence}</td>
                      <td><code>{s.fichier_local}</code></td>
                      <td>
                        <a href={s.fiche_url} target="_blank" rel="noreferrer">
                          Ouvrir fiche data.gov.ma
                        </a>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </main>
    </div>
  );
}

ReactDOM.createRoot(document.getElementById("root")).render(<App />);
