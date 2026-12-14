# Rapport de Qualité des Données (Bronze -> Silver)

Date d'exécution : `2026-12-14T12:30:30Z`

## 1. Volumétrie Bronze vs Silver

- Total établissements Silver unifiés (supérieur & post-bac) : **339**
- Audit `prive_menps` : **6387** lignes brutes, **2** doublon exact détecté, **7** lignes contenant un mot-clé supérieur/post-bac -> exclu du catalogue supérieur Gold (les CPGE privées proviennent de `cpge_prive.xlsx`).

## 2. Règles de nettoyage et déduplication appliquées

- Suppression du BOM UTF-8 (\ufeff) et normalisation des espaces dans tous les champs texte
- Conversion des chaînes 'NULL', 'nan', '-' en vraies valeurs SQL NULL (ex: cpge_prive AdresseL='NULL')
- Normalisation des noms de villes (ex: 'FEG Guelmim' -> 'Guelmim', 'Berkene' -> 'Berkane', 'Agadir (Mun.)' -> 'Agadir', arrondissements Casablanca/Rabat/Fès/Marrakech/Tanger -> ville principale, correction ENSA Safi)
- Mapping déterministe vers les 12 régions officielles du Maroc
- Fusion des établissements physiques proposant à la fois CPGE et BTS (7 fusions)
- Déduplication des établissements de formation des cadres 2014 déjà rattachés aux universités 2024-2025 (8 doublons évités)
- Marquage explicite des 3 instituts de recherche scientifique (IS Rabat, IERA Rabat, IUEAEMIA Rabat) via est_institut_recherche=True
- Exclusion auditée de prive_menps (6387 lignes scolaires K-12 dont 1 doublon exact)

## 3. Valeurs NULL résiduelles (conservées sans invention)

- `ville` : 0 valeurs NULL
- `region` : 0 valeurs NULL
- `adresse` : 13 valeurs NULL
- `telephone` : 132 valeurs NULL
- `site_web` : 296 valeurs NULL
- `effectifs_2023_2024` : 179 valeurs NULL