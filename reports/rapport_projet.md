# Rapport de Projet — AcademicPath
**Système intelligent de recommandation de parcours académiques au Maroc**  
*Contrôle Processus décisionnel Big Data — 5ᵉ année IA & Data (EMSI)*

---

## 1. Problématique et Intérêt Décisionnel

L'orientation post-Bac, post-Bac+2 et post-Bac+3 au Maroc implique un choix complexe entre universités publiques (facultés, EST, FST, ENSA, ENSAM, ENCG, FMP), classes préparatoires (CPGE publiques et privées), BTS, grandes écoles de formation des cadres et établissements privés autorisés ou reconnus par l'État.

**Problématique :** Comment exploiter les données ouvertes de l'éducation au Maroc (`data.gov.ma`) et une architecture Big Data sous Apache Spark afin de nettoyer, structurer, enrichir et analyser l'offre de formation, puis recommander des parcours académiques cohérents, vérifiés et explicables ?

**Intérêt décisionnel :**
- **Pour l'étudiant :** disposer d'une recommandation transparente fondée sur ses compétences, ses intérêts, son niveau, sa filière, sa mobilité géographique et son objectif, avec visualisation des passerelles officielles.
- **Pour le décideur / administrateur :** analyser la couverture territoriale public/privé par région et domaine via Spark SQL, surveiller la qualité des données et ingérer en temps réel de nouvelles filières accréditées via Spark Structured Streaming.

---

## 2. Sources de Données et Inventaire (`data.gov.ma`)

Les jeux de données ont été collectés via l'API CKAN officielle de `data.gov.ma` (`src/ingestion/collect_data_gov.py`) :

| ID Source | Jeu de données | Producteur | Volumétrie brute | Fiche officielle |
|---|---|---|---|---|
| `SRC-UNIV-PUB-2025` | Établissements de l'enseignement supérieur universitaire public (2024-2025) | MESRSI | 165 lignes | [data.gov.ma](https://data.gov.ma/data/fr/dataset/etablissements-de-l-enseignement-superieur-universitaire-public-ouverts) |
| `SRC-CPGE-PUB-2026` | Liste des établissements publics CPGE (Juillet 2026) | MENPS | 32 lignes | [data.gov.ma](https://data.gov.ma/data/fr/dataset/liste-des-etablissements-publics-cpge-2013-2014) |
| `SRC-CPGE-PRIV-2026` | Liste des établissements privés CPGE (Juillet 2026) | MENPS | 35 lignes | [data.gov.ma](https://data.gov.ma/data/fr/dataset/liste-des-etablissements-prive-cpge) |
| `SRC-BTS-PUB-2026` | Liste des établissements publics BTS (Juillet 2026) | MENPS | 50 lignes | [data.gov.ma](https://data.gov.ma/data/fr/dataset/liste-des-etablissements-publics-bts-2013-2014) |
| `SRC-PRIV-MENPS-2026` | Liste des établissements privés MENPS (Juillet 2026) | MENPS | 6 387 lignes | [data.gov.ma](https://data.gov.ma/data/fr/dataset/liste-des-etablissements-prives-2023) |
| `SRC-CADRES-SCI-2014` | Formation des cadres — Scientifique et technique (2014) | MESRSI | 24 lignes | [data.gov.ma](https://data.gov.ma/data/fr/dataset/etablissements-de-formation-des-cadres-formation-scientifique-et-technique-2014) |
| `SRC-CADRES-ECO-2014` | Formation des cadres — Éco., juridique, admin. et sociale (2014) | MESRSI | 14 lignes | [data.gov.ma](https://data.gov.ma/data/fr/dataset/etablissements-de-formation-des-cadres-formation-economique-juridique-administrative-et-sociale-2014) |
| `SRC-CADRES-PED-2014` | Formation des cadres — Pédagogique (2014) | MESRSI | 22 lignes | [data.gov.ma](https://data.gov.ma/data/fr/dataset/etablissements-de-formation-des-cadres-formation-pedagogique-2014) |
| `SRC-REF-PRIV-INST` | Référentiel vérifié du supérieur privé reconnu/autorisé | Sites officiels | 12 établissements | Traçabilité par URL |

---

## 3. Démarche Technique : Architecture Médaillon & Qualité

### 3.1 Couche Bronze (Parquet immuable)
Les 8 fichiers Excel bruts sont conservés tels quels dans `data/raw/` et convertis en Parquet dans `bronze/` avec métadonnées de provenance (`_source_id`, `_raw_file`, `_fiche_url`, `_ingested_at`).

### 3.2 Couche Silver (Nettoyage & Déduplication PySpark)
L'exploration des données brutes a révélé plusieurs anomalies corrigées en Silver :
- **Audit de `prive_menps.xlsx` :** Sur 6 387 lignes, 2 doublons exacts ont été détectés et l'analyse lexicale montre qu'il s'agit quasi exclusivement d'établissements scolaires (primaire/collège/lycée). Il est donc **exclu du catalogue supérieur Gold** afin de ne pas fausser l'orientation post-Bac.
- **Nettoyage des chaînes :** Suppression du BOM UTF-8 (`\ufeffAgadir` dans `formation_cadres_sci.xls`), conversion des chaînes littérales `'NULL'` (`cpge_prive.xlsx`) en vrais `NULL` SQL, correction de sigle (`ENSlASD` → `ENSIASD`).
- **Normalisation géographique :** Correction de valeurs erronées (`'FEG Guelmim'` → `'Guelmim'`, `'Berkene'` → `'Berkane'`, ENSA Safi corrigée de `'Marrakech'` à `'Safi'`, regroupement des arrondissements et suffixes `(Mun.)`/`(Arrond.)` vers les villes et les **12 régions officielles du Maroc**). `0` valeur manquante restante sur `ville` et `region`.
- **Déduplication multi-sources :**
  - **7 fusions** d'établissements physiques publics proposant à la fois CPGE et BTS (ex : *Lycée Qualifiant Moulay Ismail* à Meknès).
  - **8 doublons évités** entre les fichiers historiques 2014 (`formation_cadres`) et la liste universitaire 2024-2025.
  - **3 instituts de recherche scientifique** (`IS Rabat`, `IERA Rabat`, `IUEAEMIA Rabat`) marqués `est_institut_recherche = True`.
- **Résultat Silver :** **339 établissements** unifiés (`292` publics, `47` privés).

### 3.3 Couche Gold & Spark SQL
Le modèle relationnel Gold (`etablissement`, `formation`, `prerequis`, `accreditation`, `passerelle`, `source_donnee`, `catalogue_unifie`) regroupe **700 formations initiales** (portées à **702** après streaming) et **10 passerelles académiques** documentées.

---

## 4. Traitement Temps Réel (Spark Structured Streaming)

Un flux événementiel simulé surveille `streaming/incoming/` via `readStream` avec un schéma `StructType` strict (`event_id`, `event_type`, `formation_id`, `timestamp`, `source`, `payload`) et un checkpoint dédié :
- **Événements valides (`3` initiaux) :** `formation_added` (`FORM-STR-001`, `FORM-STR-002`) et `accreditation_updated` écrits en Parquet et fusionnés dans `catalogue_unifie`.
- **Gestion des erreurs (`1` événement test) :** L'événement `evt-0004-invalid` (type non reconnu) est routé automatiquement vers le sink `quarantine_events` avec la raison `Unsupported event_type`.

---

## 5. Machine Learning (Spark MLlib) & Recommandation

### 5.1 Clustering Exploratoire K-Means (`src/ml/kmeans_clustering.py`)
Les 700 formations sont vectorisées (`StringIndexer` + `OneHotEncoder` + `RegexTokenizer` + `HashingTF` + `IDF` + `StandardScaler`). L'évaluation sur $k \in \{3..8\}$ retient **$k = 8$** avec un **score Silhouette = `0.3576`**, permettant de regrouper le catalogue par grands pôles (CPGE Sciences, CPGE Éco, Cycle Ingénieur IA/Data, BTS DSI/SRI, Master Éco/Gestion, Doctorat Santé, etc.).

### 5.2 Moteur de Recommandation Content-Based & Passerelles
- **Justification :** En l'absence de matrice historique d'interactions étudiants-formations, ALS (filtrage collaboratif) n'est pas justifié au démarrage. Le moteur content-based calcule un score explicable :
  $$\text{Score} = 0.30\,S_{\text{compétences}} + 0.25\,S_{\text{intérêts}} + 0.20\,S_{\text{niveau/filière}} + 0.15\,S_{\text{objectifs}} + 0.10\,S_{\text{préférences}}$$
- **Règles métier strictes :** Exclusion des formations dont l'accréditation est invalide/expirée et filtrage par niveau d'accès et filière requise.
- **Évaluation sur 5 profils synthétiques :** `Precision@5 = 1.0`, `Recall@5 (borné) = 1.0`, `Couverture catalogue = 3.56%`, `Taux de données vérifiées = 100.0%`.

---

## 6. Limites et Perspectives

1. **Granularité des fichiers Open Data :** `data.gov.ma` publie les listes d'établissements sans détail exhaustif de toutes les spécialités ; les formations ont été structurées à partir des typologies officielles et devront être complétées par moissonnage des arrêtés d'accréditation MESRSI lorsque le portail sera accessible.
2. **Frais et seuils :** Conservés à `NULL` (`Non renseigné`) tant qu'ils ne sont pas vérifiés sur source officielle.
3. **Évolution vers ALS :** La collecte réelle et consentie de feedbacks (`pertinente`, `interesse`, `candidature_envisagee`) dans SQLite/MySQL permettra ultérieurement d'hybrider le content-based avec Spark MLlib ALS.
