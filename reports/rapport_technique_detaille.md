# Rapport Technique Détaillé — Projet **AcademicPath**
*Système intelligent de recommandation de parcours académiques au Maroc (Processus décisionnel Big Data — 5ᵉ année IA & Data, EMSI)*

---

## Table des matières
1. [Vue d'ensemble & Architecture globale](#1-vue-densemble--architecture-globale)
2. [Configuration système, Environnement Windows & Stockage (`config.py`, `spark_session.py`)](#2-configuration-système-environnement-windows--stockage)
3. [Phase 1 : Collecte contrôlée & Audit des données brutes (`data.gov.ma`)](#3-phase-1--collecte-contrôlée--audit-des-données-brutes-datagovma)
4. [Phase 2 : Couche Bronze (Ingestion immuable en Parquet)](#4-phase-2--couche-bronze-ingestion-immuable-en-parquet)
5. [Phase 3 : Couche Silver (Nettoyage, Normalisation, Déduplication & Audit Qualité)](#5-phase-3--couche-silver-nettoyage-normalisation-déduplication--audit-qualité)
6. [Phase 4 : Couche Gold, Enrichissement vérifié & Requêtes Spark SQL](#6-phase-4--couche-gold-enrichissement-vérifié--requêtes-spark-sql)
7. [Phase 5 : Traitement Temps Réel avec Spark Structured Streaming](#7-phase-5--traitement-temps-réel-avec-spark-structured-streaming)
8. [Phase 6 : Feature Engineering & Clustering K-Means (Spark MLlib)](#8-phase-6--feature-engineering--clustering-k-means-spark-mllib)
9. [Phase 7 : Moteur de Recommandation Content-Based, Parcours & Évaluation](#9-phase-7--moteur-de-recommandation-content-based-parcours--évaluation)
10. [Phase 8 : Base applicative SQLite, Backend FastAPI & Frontend React/Plotly](#10-phase-8--base-applicative-sqlite-backend-fastapi--frontend-reactplotly)
11. [Phase 9 : Notebooks Jupyter, Tests `pytest` & Limites du projet](#11-phase-9--notebooks-jupyter-tests-pytest--limites-du-projet)

---

## 1. Vue d'ensemble & Architecture globale

**AcademicPath** répond à la problématique suivante : *comment exploiter les données ouvertes de l'éducation au Maroc (`data.gov.ma`) avec Apache Spark pour nettoyer, unifier, analyser et enrichir le catalogue national de l'enseignement supérieur (public et privé), ingérer des mises à jour en temps réel et recommander des formations et parcours académiques explicables ?*

### Flux bout-en-bout des données
```text
[Portail data.gov.ma (API CKAN)] + [Référentiel privé & passerelles vérifiés]
        │
        ▼  (collect_data_gov.py + excel_reader.py)
[data/raw/*.xlsx, *.xls + sources_inventory.json]
        │
        ▼  (bronze_ingest.py — PySpark)
[F:\AcademicPath_data\bronze\*]  (Parquet brut immuable + métadonnées provenance)
        │
        ▼  (silver_transform.py — PySpark)
[F:\AcademicPath_data\silver\etablissement]  (339 établissements nettoyés & dédupliqués)
        │
        ▼  (gold_build.py — PySpark + Spark SQL)
[F:\AcademicPath_data\gold\*]  (etablissement, formation, prerequis, accreditation, passerelle, source_donnee, catalogue_unifie)
        ▲
        │  (stream_processor.py — Spark Structured Streaming : valid_events -> merge Gold | erreurs -> quarantine_events)
[F:\AcademicPath_data\streaming\incoming\*.json]
        │
        ▼  (build_features.py + kmeans_clustering.py — Spark MLlib)
[ml_features + formations_clusters (k=8, Silhouette=0.3576)]
        │
        ▼  (content_recommender.py + database/db.py)
[Backend FastAPI (backend/app.py, routes/api.py, spark_service.py)]
        │
        ▼  (HTTP REST JSON + Static SPA)
[Frontend React 18 + Plotly.js (frontend/index.html, app.js, styles.css)]
```

---

## 2. Configuration système, Environnement Windows & Stockage

Plusieurs contraintes techniques réelles de la machine locale ont été résolues proprement dans le code :

### 2.1 Centralisation des chemins (`src/config.py`)
- Le lecteur `C:` ne disposait plus que de **11,1 Mo** au démarrage (puis **0 octet** lors de la création de `backend/app.py`), alors que le lecteur `F:` dispose de **679,4 Go**.
- Nous avons donc déplacé le workspace `AcademicPath` vers **`F:\AcademicPath`**, et configuré `src/config.py` avec la logique suivante :
  - `RAW_DIR = PROJECT_ROOT / "data" / "raw"` : les petits fichiers Excel bruts (~1 Mo au total) restent dans le dépôt pour la reproductibilité et la remise du projet.
  - `RUNTIME_DATA_DIR` : pointe par défaut vers `F:\AcademicPath_data` si `F:\` existe, sinon vers `PROJECT_ROOT / "data"` (surchargeable par la variable d'environnement `ACADEMICPATH_DATA_DIR`, par exemple `/dbfs/FileStore/academicpath_data` sur **Databricks**).
  - Les dossiers `BRONZE_DIR`, `SILVER_DIR`, `GOLD_DIR`, `STREAMING_DIR` (`incoming`, `processed`, `checkpoint`), `SPARK_TMP_DIR` (`spark_tmp`) et `DB_PATH` (`database/academicpath.db`) sont créés automatiquement par `ensure_runtime_dirs()`.

### 2.2 Alignement PySpark 4.2.0 / Java / Hadoop (`src/spark_session.py`)
- Sur cette machine, `SPARK_HOME` pointait vers un ancien Spark 3.5.1 alors que `pyspark 4.2.0` est installé dans Python 3.11.9, provoquant l'erreur `TypeError: 'JavaPackage' object is not callable` au démarrage de `SparkSession`. De plus, `JAVA_HOME` pointait vers `jdk-11` alors que `jdk-21` est présent.
- La fonction `get_spark_session()` dans `src/spark_session.py` :
  1. Réutilise `SparkSession.getActiveSession()` si le code tourne déjà dans un cluster (ex. **Databricks**).
  2. Sous Windows (`_configure_windows_env()`), retire un `SPARK_HOME` 3.5 incompatible, bascule `JAVA_HOME` sur `jdk-21` si présent, conserve `HADOOP_HOME = C:\hadoop` (`winutils.exe` présent), et redirige `TEMP`, `TMP` et `spark.local.dir` vers `F:\AcademicPath_data\spark_tmp`.
  3. Configure la compression Parquet `snappy`, le fuseau `UTC`, et `spark.driver.memory = 2g`.

---

## 3. Phase 1 : Collecte contrôlée & Audit des données brutes (`data.gov.ma`)

### 3.1 Collecte via API CKAN (`src/ingestion/collect_data_gov.py`)
Au lieu de télécharger les fichiers manuellement sans traçabilité, `collect_all()` interroge l'endpoint officiel `https://data.gov.ma/data/api/3/action/package_show` pour les 8 jeux de données ciblés, télécharge chaque ressource dans `data/raw/`, calcule son empreinte cryptographique **SHA-256** (`_sha256_file`) et écrit `data/raw/sources_inventory.json` + `reports/inventaire_sources.md` :

| ID Source | Fichier local | Organisme | Lignes brutes | Taille (octets) | Rôle & vigilance |
|---|---|---|---:|---:|---|
| `SRC-UNIV-PUB-2025` | `universites_publiques.xlsx` | MESRSI | 165 | 290 189 | 162 établissements de formation + 3 instituts de recherche (12 universités) |
| `SRC-CPGE-PUB-2026` | `cpge_public.xlsx` | MENPS | 32 | 12 356 | Centres publics CPGE (version Juillet 2026) |
| `SRC-CPGE-PRIV-2026` | `cpge_prive.xlsx` | MENPS | 35 | 12 888 | Centres privés CPGE (version Juillet 2026) |
| `SRC-BTS-PUB-2026` | `bts_public.xlsx` | MENPS | 50 | 14 306 | Centres publics BTS (version Juillet 2026) |
| `SRC-PRIV-MENPS-2026` | `prive_menps.xlsx` | MENPS | 6 387 | 614 855 | Enseignement privé MENPS (majoritairement K-12 scolaire) |
| `SRC-CADRES-SCI-2014` | `formation_cadres_sci.xls` | MESRSI | 24 | 28 672 | Écoles/instituts scientifiques et techniques (2014) |
| `SRC-CADRES-ECO-2014` | `formation_cadres_eco.xls` | MESRSI | 14 | 32 256 | Écoles économiques, juridiques, administratives (2014) |
| `SRC-CADRES-PED-2014` | `formation_cadres_ped.xls` | MESRSI | 22 | 30 720 | Établissements de formation pédagogique (2014) |

*(Note : le domaine `www.enssup.gov.ma` étant injoignable par DNS lors de la collecte, les listes officielles du portail `data.gov.ma` ont été complétées par un référentiel institutionnel vérifié.)*

### 3.2 Lecteur Excel sans dépendance lourde (`src/ingestion/excel_reader.py`)
Puisque `pip install openpyxl` échouait à cause de l'espace disque initial sur `C:`, nous avons implémenté un lecteur `.xlsx` pur Python (`read_xlsx_sheets()`) basé uniquement sur la bibliothèque standard (`zipfile` + `xml.etree.ElementTree`) qui décode `xl/sharedStrings.xml`, `xl/workbook.xml`, `xl/_rels/workbook.xml.rels`, les références de cellules (`_col_letters_to_index`), les chaînes inline (`inlineStr`) et détecte automatiquement la ligne d'en-tête. Les anciens `.xls` sont lus via `xlrd`.

### 3.3 Anomalies réelles découvertes à l'inspection (`src/ingestion/inspect_raw_files.py`)
L'inspection consignée dans `reports/raw_schema_inspection.json` a révélé des problèmes concrets :
1. `universites_publiques.xlsx` : `Ville = "FEG Guelmim"` (nom d'établissement collé dans la ville), `Berkene` au lieu de `Berkane`, `ENSA Safi` localisée par erreur à `Marrakech`, `ENSlASD Taroudant` avec un `l` minuscule, `8` adresses nulles, `10` téléphones nuls, `13` fax nuls.
2. `cpge_prive.xlsx` : la colonne `AdresseL` contient la chaîne littérale `"NULL"` (ex. *romandie*) au lieu d'une valeur nulle, plus `1` valeur manquante réelle.
3. `formation_cadres_sci.xls` : caractère invisible UTF-8 BOM `\ufeff` devant `Agadir` (`"\ufeffAgadir"`).
4. `prive_menps.xlsx` : `6 387` établissements comme *"Ecole Kamil"* ou *"groupe scolaire afdal casa nord"* (enseignement primaire/collège/lycée), avec doublon exact détecté.
5. Chevauchement physique : certains lycées publics (ex. *Lycée Qualifiant Moulay Ismail* à Meknès, *Lycée Qualifiant Al-Khansaa* à Casablanca) apparaissent à la fois dans `cpge_public.xlsx` et `bts_public.xlsx`, et certaines écoles de `formation_cadres_*.xls` (ENS, ENSIAS, EMI, ENSAM) figurent déjà dans `universites_publiques.xlsx`.

---

## 4. Phase 2 : Couche Bronze (Ingestion immuable en Parquet)

Dans `src/ingestion/bronze_ingest.py` (`ingest_raw_to_bronze()`):
- Chaque fichier Excel est lu feuille par feuille, les noms de colonnes sont assainis (`_sanitize_col()` remplace `\n` et caractères spéciaux pour compatibilité Parquet).
- Toutes les valeurs sont conservées au format chaîne de caractères nettoyée (aucune coercition silencieuse de type qui ferait perdre de l'information brute).
- Cinq colonnes de lignage (provenance) sont ajoutées à chaque table : `_source_id`, `_raw_file`, `_sheet_name`, `_fiche_url`, `_ingested_at`.
- Résultat : 8 tables Parquet écrites dans `F:\AcademicPath_data\bronze\` (`bts_public` = 50, `cpge_prive` = 35, `cpge_public` = 32, `formation_cadres_eco` = 14, `formation_cadres_ped` = 22, `formation_cadres_sci` = 24, `prive_menps` = 6 387, `universites_publiques` = 165).

---

## 5. Phase 3 : Couche Silver (Nettoyage, Normalisation, Déduplication & Audit Qualité)

Dans `src/preprocessing/silver_transform.py` (`run_silver_pipeline()`), chaque table Bronze est auditée et transformée en une table unifiée `F:\AcademicPath_data\silver\etablissement` :

1. **Audit de `prive_menps`** :
   - Sur `6 387` lignes, `dropDuplicates(["NOM_ETABL", "LL_COM", "AdresseL"])` détecte `2` doublons exacts, et la recherche par regex `(universit|sup[eé]rieur|ing[eé]nieur|bts|cpge|institut sup)` ne trouve que `7` occurrences.
   - Décision tracée dans `reports/data_quality_report.json` : exclusion du catalogue supérieur Gold ; les CPGE privées proviennent du fichier dédié `cpge_prive.xlsx`.
2. **Nettoyage textuel (`_clean_text`)** : suppression du BOM `\ufeff` et du caractère invisible `\u200b`, compactage des espaces multiples, transformation de `""`, `"NULL"`, `"NAN"`, `"NONE"`, `"N/A"`, `"-"` en vraies valeurs SQL `None`.
3. **Normalisation géographique (`_normalize_city`, `_infer_region`)** :
   - Suppression des suffixes administratifs `(Mun.)`, `(Arrond.)`, `(AC)` dans `LL_COM`.
   - Regroupement des arrondissements urbains (ex. *Anfa*, *Mers-Sultan*, *Sidi Belyout*, *Aïn-Chock* → `Casablanca` ; *Agdal Ryad*, *Hassan* → `Rabat`) via `LL_PROV` + `LL_COM`.
   - Correction des anomalies (`FEG Guelmim` → `Guelmim`, `Berkene` → `Berkane`, `ENSA Safi` → `Safi`) et mapping déterministe vers les **12 régions officielles du Maroc** (`CITY_TO_REGION` et `REGION_NORMALIZATION`).
   - Résultat : **`0` NULL** sur `ville` et `region`.
4. **Typologie & Instituts de recherche (`_infer_univ_type`, `RESEARCH_INSTITUTES_ABR`)** :
   - Classification automatique des établissements (`ENSA`, `ENSAM`, `ENSIAS`, `EMI`, `ENCG`, `EST`, `FST`, `FSJES`, `FMP`, `FS`, `FLSH`, `ENS`, `ESEF`, etc.).
   - Marquage explicite des **3 instituts de recherche scientifique** (`IS Rabat`, `IERA Rabat`, `IUEAEMIA Rabat`) avec `est_institut_recherche = True` pour ne pas leur rattacher de licences/diplômes post-Bac par erreur.
5. **Déduplication multi-sources (`_canonical_key`)** :
   - **7 fusions** d'établissements publics abritant CPGE et BTS (le champ `voies_proposees` devient `"BTS,CPGE"` et `source_id` conserve les deux IDs sources).
   - **8 doublons évités** entre les fichiers 2014 `formation_cadres` et `universites_publiques` 2024-2025, tout en conservant les Grandes Écoles hors-université (`EHTP`, `AIAC`, `ISCAE`, `ENA`, `ESITH`, `ISPM`, `ISEM`, etc.).
6. **Intégration du supérieur privé vérifié** : ajout des **12 établissements** de `VERIFIED_PRIVATE_ESTABLISHMENTS` (`UIR`, `UM6P`, `UEMF`, `EMSI Casablanca`, `EMSI Rabat`, `Mundiapolis`, `UPM`, `UIC`, `HEM`, `ESCA`, `Universiapolis`, `UPF`) avec leur `statut_autorisation` (`reconnu_etat` ou `autorise`) et leur URL officielle.
7. **Bilan Silver** : **339 établissements** typés et écrits en Parquet (`13` adresses nulles, `132` téléphones nuls, `296` sites web nuls, `179` effectifs nuls — **aucune donnée manquante n'est inventée**).

---

## 6. Phase 4 : Couche Gold, Enrichissement vérifié & Requêtes Spark SQL

### 6.1 Modèle relationnel Gold (`src/preprocessing/gold_build.py`)
Les fichiers publics ne contenant pas les programmes détaillés, `run_gold_pipeline()` sépare strictement **établissement** et **formation** en appliquant `PROGRAM_TEMPLATES` (uniquement aux `336` établissements qui ne sont pas des instituts de recherche) :
- `etablissement` (`339` lignes)
- `formation` (`700` lignes initiales, avec schéma `StructType` explicite pour typer `frais_annuels_mad` en `DoubleType` entièrement à `NULL`)
- `prerequis` (`700` lignes : `diplome_requis`, `filiere_requise`, `matieres`, `niveau_minimum`, `concours`)
- `accreditation` (`700` lignes : `statut = 'valide'`, `date_debut`, `date_fin`, `source_id`, `source_url`)
- `passerelle` (`10` transitions `PASS-001` à `PASS-010`, distinguant `officiel` comme `CPGE -> Cycle Ingénieur via CNC` et `piste_a_verifier` comme `BTS -> Cycle Ingénieur`)
- `source_donnee` (`9` sources officielles tracées)
- `catalogue_unifie` (vue dénormalisée construite par `JOIN` Spark SQL sur `formation ⋈ etablissement ⟕ prerequis ⟕ accreditation`).

### 6.2 Agrégations décisionnelles Spark SQL exécutées (`analytics_summary.json`)
- **Par secteur :** `public = 292` établissements, `prive = 47` établissements (`35` CPGE privés + `12` établissements supérieurs privés).
- **Top régions (public) :** `Rabat-Salé-Kénitra` (`60`), `Casablanca-Settat` (`59`), `Fès-Meknès` (`34`), `Tanger-Tétouan-Al Hoceïma` (`30`), `Marrakech-Safi` (`28`).
- **Par niveau d'accès :** `Bac = 585` formations, `Bac+2 = 76`, `Bac+3 = 39`.
- **Top domaines & types :** `Sciences & Ingénierie / CPGE` (`134`), `Informatique, IA & Data / BTS` (`100`), `Économie, Gestion & Commerce / CPGE` (`67`), `Informatique, IA & Data / Cycle Ingénieur` (`61`), `Économie, Gestion & Commerce / BTS` (`50`).

---

## 7. Phase 5 : Traitement Temps Réel avec Spark Structured Streaming

Implémenté dans `src/streaming/stream_processor.py` et `src/streaming/simulate_events.py` :
- **Source en streaming :** `spark.readStream.schema(EVENT_SCHEMA).option("maxFilesPerTrigger", 10).json(STREAMING_INCOMING_DIR)` avec un schéma `StructType` strict (`event_id`, `event_type`, `formation_id`, `timestamp`, `source`, `payload` imbriqué de 23 champs).
- **Checkpointing :** `F:\AcademicPath_data\streaming\checkpoint\events_router` garantit que chaque fichier JSON déposé n'est traité qu'une seule fois.
- **Validation & Quarantaine (`_route_microbatch` via `foreachBatch`) :**
  - Les événements valides (`event_id` non vide, `event_type` dans `VALID_EVENT_TYPES`, `timestamp` et `payload` présents) sont ajoutés à `valid_events` (Parquet).
  - Tout événement non conforme est routé vers `quarantine_events` (Parquet) avec une colonne `error_reason`.
- **Démonstration exécutée :** 4 fichiers déposés (`evt-0001`, `evt-0002` `formation_added`, `evt-0003` `accreditation_updated`, et `evt-0004-invalid` de type `unknown_event_type`) → **`3` événements valides** ingérés, **`1` événement en quarantaine** (`Unsupported event_type`), et **`2` nouvelles formations fusionnées dans Gold `catalogue_unifie`** (`700 → 702` formations).

---

## 8. Phase 6 : Feature Engineering & Clustering K-Means (Spark MLlib)

### 8.1 Pipeline de caractéristiques (`src/feature_engineering/build_features.py`)
`build_ml_features()` enchaîne dans un `Pipeline` Spark MLlib :
1. **Variables catégorielles** (`domaine`, `type_formation`, `niveau_acces`, `secteur`, `region`) → `StringIndexer(handleInvalid="keep")` + `OneHotEncoder(dropLast=False)`.
2. **Texte descriptif combiné** (`nom_formation + domaine + specialite + competences_associees + debouches_professionnels`) → `RegexTokenizer` + `HashingTF(numFeatures=64)` + `IDF`.
3. **Variable numérique** (`duree_num`) → `VectorAssembler` + `StandardScaler(withStd=True, withMean=False)` → vecteur `features` écrit dans `gold/ml_features`.

### 8.2 Clustering K-Means (`src/ml/kmeans_clustering.py`)
- `run_kmeans_clustering()` teste $k \in \{3, 4, 5, 6, 7, 8\}$ avec `seed=42`, `maxIter=30` et évalue chaque partition via `ClusteringEvaluator(metricName="silhouette")` :
  - `k=3`: `0.2016` | `k=4`: `0.1830` | `k=5`: `0.2588` | `k=6`: `0.2867` | `k=7`: `0.2070` | **`k=8`: `0.3576`** (meilleur $k$ retenu, `wssse = 41628.95`).
- Chaque cluster reçoit un libellé interprétable (ex. *Cluster 4 : Informatique, IA & Data (Cycle Ingénieur)* — `61` formations ; *Cluster 0 : Économie, Gestion & Commerce (Master)* — `39` formations) exporté dans `gold/formations_clusters` et `reports/kmeans_summary.json`.

---

## 9. Phase 7 : Moteur de Recommandation Content-Based, Parcours & Évaluation

Implémenté dans `src/recommendation/content_recommender.py` (`AcademicRecommender`) :
- **Pourquoi Content-Based et pas ALS ?** Aucun jeu de données public marocain ne contient de matrice historique d'interactions étudiants-formations ; ALS est donc documenté comme évolution future une fois des feedbacks réels collectés.
- **Filtrage métier strict (avant calcul de score) :**
  1. `_is_accreditation_valid()` : exclut les formations dont `statut_accreditation != 'valide'` ou dont `date_fin_accreditation` est dépassée (sauf option explicite).
  2. Niveau d'accès : compare `niveau_acces` au `niveau_actuel` de l'étudiant (`Bac`, `Bac+2`, `Bac+3`).
  3. `_is_filiere_compatible()` : vérifie la compatibilité entre la filière de l'étudiant et `filiere_requise` (avec règles d'équivalence marocaines, ex. `SM`/`MP` ↔ `Mathématiques/Informatique`).
- **Score de compatibilité explicable (0 à 100%) :**
  $$\text{Score} = 0.30\,S_{\text{compétences}} + 0.25\,S_{\text{intérêts}} + 0.20\,S_{\text{niveau/filière}} + 0.15\,S_{\text{objectifs}} + 0.10\,S_{\text{préférences}}$$
  Chaque recommandation retourne `score_breakdown`, la liste `raisons`, `informations_manquantes` (signalant les frais non renseignés), `source_url` et `cluster_label`.
- **Parcours multi-étapes (`build_pathways`) :** parcourt la table Gold `passerelle` pour générer des trajectoires jusqu'à 3 étapes (ex. `CPGE → Cycle Ingénieur`, `DUT → Licence Professionnelle → Master`) en affichant le badge `officiel` ou `piste_a_verifier` et les conditions d'admission.
- **Évaluation sur 5 profils synthétiques (`evaluate_on_benchmark`, `reports/recommendation_evaluation.json`) :**
  - `mean_precision_at_k` (`k=5`) = **`1.0`**, `mean_recall_at_k_capped` = **`1.0`**, `catalog_coverage_pct` = **`3.56%`**, `taux_donnees_verifiees_pct` = **`100.0%`**.

---

## 10. Phase 8 : Base applicative SQLite, Backend FastAPI & Frontend React/Plotly

### 10.1 Base de données applicative (`database/db.py`)
- Tables SQLite dans `F:\AcademicPath_data\database\academicpath.db` (architecture SQL standard facilement migrable vers MySQL) :
  - `profil_etudiant` (incluant `est_demonstration` et `consentement_rgpd`), pré-alimentée avec 3 profils démo (`DEMO-BAC-IA`, `DEMO-BAC2-DATA`, `DEMO-BAC-ECO`).
  - `feedback` (`pertinente`, `non_pertinente`, `interesse`, `candidature_envisagee`).
  - `favoris` (contrainte `UNIQUE(id_profil, id_formation)`).

### 10.2 API REST FastAPI (`backend/app.py`, `backend/routes/api.py`, `backend/services/spark_service.py`)
Endpoints exposés :
- `GET /api/health`
- `GET /api/profiles`, `GET /api/profile/{id_profil}`, `POST /api/profile`
- `GET /api/formations` (recherche et filtres multi-critères), `GET /api/filters`
- `POST /api/recommendations`
- `GET /api/pathways` & `POST /api/pathways`
- `POST /api/feedback` & `GET /api/feedback`
- `POST /api/favorites/toggle` & `GET /api/favorites/{id_profil}`
- `GET /api/dashboard/summary` (agrégats Spark SQL, métriques K-Means, qualité, évaluation, sources, état streaming)
- `POST /api/admin/import` & `POST /api/admin/streaming/simulate` (émet un événement JSON et déclenche Spark Structured Streaming en direct + rechargement Gold).

### 10.3 Interface Web SPA (`frontend/index.html`, `frontend/app.js`, `frontend/styles.css`)
Développée en **React 18 + Plotly.js** servie directement par FastAPI (sans nécessiter Node.js) avec 6 vues :
1. **Accueil** (limites du MVP, KPIs temps réel, profils démo)
2. **Profil & Recommandations** (formulaire profil + consentement, classement pondéré, barres de décomposition, boutons Favoris / Feedback / Comparer / Parcours)
3. **Parcours (Passerelles)** (trajectoires multi-étapes officielles vs pistes à vérifier)
4. **Catalogue & Comparateur** (`702` formations filtrables + tableau comparatif jusqu'à 3 formations)
5. **Dashboard Décisionnel** (4 graphiques interactifs Plotly : régions public/privé, domaines, courbe Silhouette K-Means, répartition des 8 clusters + qualité + évaluation)
6. **Admin & Streaming** (simulateur temps réel Structured Streaming + journaux valides/quarantaine + inventaire traçable `data.gov.ma`).

---

## 11. Phase 9 : Notebooks Jupyter, Tests `pytest` & Limites du projet

- **6 Notebooks exécutables** générés par `src/build_notebooks.py` dans `F:\AcademicPath\notebooks\` (`01_data_exploration.ipynb` à `06_recommendation_evaluation.ipynb`), compatibles exécution locale et **Databricks**.
- **Suite de tests automatisés (`tests/test_academicpath.py`)** : **6/6 tests réussis** en `2.54s` couvrant lecture brute, règles Silver, jointures Gold, filtre d'accréditation, streaming/K-Means et parcours API bout-en-bout (`TestClient`).
- **Lanceur Windows** : `run_app.bat` et `python -m uvicorn backend.app:app --app-dir F:\AcademicPath --host 127.0.0.1 --port 8000` (testé en direct : `/api/health` → `200`, `702` formations, `339` établissements).

### Limites à exposer lors de la soutenance
1. Les fichiers publics `data.gov.ma` recensent les **établissements**, non la liste exhaustive des filières ou frais ; ces éléments proviennent de modèles vérifiés et les frais inconnus restent à `NULL`.
2. Le streaming est une **simulation contrôlée** par dépôt progressif de fichiers JSON (`data.gov.ma` ne fournissant pas de flux continu natif).
3. L'évaluation quantitative repose sur **5 profils synthétiques** en l'absence d'historique réel d'orientations passées.
