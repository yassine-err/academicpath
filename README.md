# AcademicPath — Système Intelligent de Recommandation de Parcours Académiques au Maroc

**Module :** Processus décisionnel Big Data (5ᵉ année IA & Data — EMSI)  
**Enseignants :** Pr. Boubker Sbihi & Pr. Ghizlane Bouahouat  

---

## 1. Objectif du projet

**AcademicPath** est une application d'aide à l'orientation académique exploitant les données ouvertes de l'éducation au Maroc (`data.gov.ma`) et un pipeline **Apache Spark** complet :

1. **Collecte contrôlée (`src/ingestion/collect_data_gov.py`)** via l'API CKAN officielle de `data.gov.ma` avec inventaire complet des URLs, licences et empreintes SHA-256.
2. **Architecture Médaillon Parquet (`Bronze → Silver → Gold`)** sous PySpark & Spark SQL.
3. **Traitement temps réel (`Spark Structured Streaming`)** avec schéma explicite, validation, quarantaine des événements invalides, checkpoints et fusion dans le catalogue Gold.
4. **Machine Learning (`Spark MLlib`)** : Feature Engineering (`OneHotEncoder`, `HashingTF`, `IDF`, `StandardScaler`), clustering exploratoire `K-Means` évalué au score Silhouette, et moteur de recommandation `Content-Based` pondéré et explicable + constructeur de parcours multi-étapes (`passerelle`).
5. **Application Web (`FastAPI` + `React 18` + `Plotly.js` + `SQLite`)** : Profils étudiants, recommandations expliquées, comparateur, parcours, dashboard décisionnel et simulateur streaming.

---

## 2. Installation et Lancement

### Prérequis
- Python 3.11+
- Java JDK 17 ou 21 (pour PySpark)
- Dépendances Python :
```bash
pip install -r requirements.txt
```

### Exécuter le pipeline Big Data complet (de zéro)
```bash
# 1. Collecte data.gov.ma -> data/raw/
python src/ingestion/collect_data_gov.py

# 2. Couches Bronze -> Silver -> Gold (Parquet + Spark SQL)
python src/ingestion/bronze_ingest.py
python src/preprocessing/silver_transform.py
python src/preprocessing/gold_build.py

# 3. Feature Engineering & Clustering K-Means (Spark MLlib)
python src/feature_engineering/build_features.py
python src/ml/kmeans_clustering.py

# 4. Simulation et traitement Spark Structured Streaming
python src/streaming/simulate_events.py
python src/streaming/stream_processor.py

# 5. Évaluation du moteur de recommandation
python src/recommendation/content_recommender.py
```

### Lancer l'application Web (Backend FastAPI + Interface React/Plotly)
```bash
uvicorn backend.app:app --host 127.0.0.1 --port 8000 --reload
```
Ouvrir ensuite dans le navigateur : **http://127.0.0.1:8000/**  
Documentation interactive OpenAPI (Swagger) : **http://127.0.0.1:8000/docs**

### Exécuter la suite de tests (`pytest`)
```bash
pytest -v tests/test_academicpath.py
```

---

## 3. Notebooks Jupyter & Exécution Databricks (Bonus)

Les 6 notebooks commentés et exécutables se trouvent dans `notebooks/` :
- `01_data_exploration.ipynb`
- `02_data_quality.ipynb`
- `03_spark_sql.ipynb`
- `04_structured_streaming.ipynb`
- `05_kmeans.ipynb`
- `06_recommendation_evaluation.ipynb`

Pour exécuter sur **Databricks** : importer le dépôt dans *Databricks Workspace / Repos*, définir la variable d'environnement `ACADEMICPATH_DATA_DIR=/dbfs/FileStore/academicpath_data`, et exécuter les notebooks `01` à `06` dans l'ordre (`src/spark_session.py` détecte automatiquement la `SparkSession` active de Databricks).

---

## 4. Limites connues et transparence

- Les fichiers publics `data.gov.ma` listent les **établissements** mais pas le détail exhaustif de chaque programme ; les filières et passerelles ont été modélisées à partir des référentiels officiels et identifiées par leur URL source.
- Le fichier `prive_menps.xlsx` (6 387 lignes) correspond majoritairement à l'enseignement scolaire privé (K-12) et est audité puis exclu du catalogue supérieur Gold ; le secteur privé supérieur repose sur `cpge_prive.xlsx` (`data.gov.ma`) et un référentiel vérifié d'établissements reconnus/accrédités.
- Les frais annuels non vérifiés restent à `NULL` (`Non renseigné`).
- L'évaluation `Precision@5` porte sur 5 profils synthétiques en l'absence de matrice historique d'interactions réelles (justifiant l'approche Content-Based plutôt qu'ALS).
