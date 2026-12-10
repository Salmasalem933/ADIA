# MoodFlix – Partie Étudiante 2 : Lakehouse Hudi + orchestration Airflow

Ce dossier contient tout ce que le cahier des charges demande à l'Étudiante 2 :
tables Hudi Silver et Gold, upsert, requête incrémentale, time travel, compaction,
3 DAG Airflow, contrôles de qualité, et les services Docker `airflow` + `postgres`.

## Correspondance avec le cahier des charges (section 7)

| Tâche demandée | Fichier |
|---|---|
| Configurer Hudi dans Spark | `spark/common.py` (`get_spark`, versions fixées en tête de fichier) |
| Silver `ratings` (MoR, clé `user_id`+`movie_id`, pré-combinaison `timestamp`) | `spark/02_silver_ratings.py` |
| Silver `movies` (COW, genres séparés) | `spark/01_silver_movies.py` |
| Upsert des notes modifiées | `spark/03_upsert_demo.py` |
| Requête incrémentale + time travel | `spark/04_incremental_timetravel.py` |
| Tables Gold dans Hudi | `spark/05_gold_tables.py` (`films_populaires`, `stats_genres`), `spark/07_als_reco_gold.py` (`reco_par_mood`, `metriques_modele`) |
| Compaction | `spark/06_compaction.py` |
| Contrôles de qualité | `spark/08_quality_checks.py` |
| 3 DAG Airflow | `airflow/dags/dag_ingestion_quotidien.py`, `dag_reentrainement_als.py`, `dag_qualite_evaluation.py` |
| Docker `airflow` + `postgres` | `docker-compose.yml`, `Dockerfile.airflow` |

`reco_servies` (streaming des demandes d'humeur) reste à l'Étudiante 3.
`07_als_reco_gold.py` est une version d'intégration : l'Étudiante 3 peut la remplacer par son modèle
réglé, tant que les tables Gold gardent les mêmes noms et colonnes.

## Contrats d'interface respectés

- Chemins : `silver/ratings`, `silver/movies`, `gold/reco_par_mood`, `gold/films_populaires`, `gold/metriques_modele`.
- Clé Hudi des notes : `user_id,movie_id` ; pré-combinaison : `timestamp`.
- Humeurs : `joyeux, detente, aventure, emotion, frisson, curiosite`.
- Gold `reco_par_mood` : clé `user_id,mood,rank`, colonnes `user_id, mood, rank, movie_id, title, genres, als_score, mood_match, final_score, run_ts`.
- Gold `metriques_modele` : colonnes `run_id, model, metric, value, run_ts`.

## Lancer en local (Windows, sans Docker)

Prérequis : venv actif avec **Python 3.11 ou 3.12** (PySpark 3.5.3 ne supporte pas Python 3.13 : les workers Python plantent), Java 11/17, `C:\hadoop\bin\winutils.exe` (déjà installé pour la partie précédente),
données dans `data\ml-latest-small\` (`ratings.csv`, `movies.csv`), connexion internet au premier lancement
(Spark télécharge le jar Hudi, environ 100 Mo).

```powershell
pip install -r requirements.txt
.\scripts\run_demo.ps1
```

Ou étape par étape :

```powershell
python spark/01_silver_movies.py
python spark/02_silver_ratings.py          # crée Silver ratings (MoR)
python spark/03_upsert_demo.py             # ~7 % de notes modifiées, aucun doublon créé
python spark/04_incremental_timetravel.py  # requête incrémentale + time travel
python spark/06_compaction.py
python spark/07_als_reco_gold.py           # ALS + humeur -> Gold
python spark/05_gold_tables.py
python spark/08_quality_checks.py
```

Les tables sont écrites dans `lakehouse\silver\...` et `lakehouse\gold\...`.

## Lancer avec Docker (Airflow)

```powershell
copy .env.example .env
docker compose build
docker compose up -d
```

Interface Airflow : http://localhost:8080 (utilisateur `admin`, mot de passe `admin`).
Activer les 3 DAG puis cliquer sur « Trigger » dans cet ordre : `dag_ingestion_quotidien`,
`dag_reentrainement_als`, `dag_qualite_evaluation`. Planification : 01h00, 02h00 et 03h00 chaque jour.

Les jobs Spark tournent en mode `local[2]` dans le conteneur Airflow. Pour utiliser le cluster de
l'Étudiante 3, définir `SPARK_MASTER=spark://spark-master:7077` dans `.env`.
Pour utiliser MinIO (Étudiante 1) : `STORAGE_MODE=s3` et `SILVER_SOURCE=bronze`,
avec les services `minio` ajoutés au même `docker-compose.yml` final.

## Démonstration à préparer pour la soutenance

1. `02_silver_ratings.py` : table MoR créée, N notes.
2. `03_upsert_demo.py` : le nombre de notes ne change pas (« Pas de doublon créé : OUI »).
3. `04_incremental_timetravel.py` : seules les notes modifiées apparaissent dans la requête incrémentale ; on voit l'ancienne et la nouvelle valeur d'une même clé ; la vue `read_optimized` montre encore l'ancienne valeur avant compaction.
4. `06_compaction.py` puis relancer `04` : la vue `read_optimized` voit la nouvelle valeur.
5. Airflow : les 3 DAG au vert ; provoquer un échec qualité (ex. `RMSE_MAX=0.1`) pour montrer l'alerte dans `reports/alerts.log`.

## Questions probables

- **MoR ou COW ?** Silver `ratings` est mis à jour souvent (upsert) : MoR écrit les changements dans des fichiers log (écriture rapide) et la compaction les fusionne plus tard. `movies` change peu et est lu souvent : COW.
- **À quoi sert le champ de pré-combinaison ?** Si deux versions de la même clé arrivent, Hudi garde celle dont le `timestamp` est le plus grand.
- **Pourquoi pas de partition ?** Les volumes (100K à 1M de notes) ne justifient pas de partitionner.
- **Pourquoi Hudi plutôt que Parquet seul ?** Parquet ne permet ni upsert, ni requête incrémentale, ni historique.

## Limites connues

- Le téléchargement du bundle Hudi nécessite internet au premier lancement.
- La compaction par procédure SQL (`run_compaction`) dépend de la version de Hudi ; en cas d'échec le script affiche un message `[INFO]` sans bloquer le DAG.
- Les scripts ont été vérifiés pour la syntaxe ; l'exécution complète avec Hudi doit être testée sur votre machine (versions à confirmer en phase 1 du planning).
