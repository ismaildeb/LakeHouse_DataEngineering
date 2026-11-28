# Pipeline Lakehouse Olist

Projet personnel de Data Engineering appliqué au jeu de données public Olist.

J’ai conçu ce pipeline pour traiter neuf fichiers CSV avec une architecture médaillon Bronze/Silver/Gold, des contrôles de qualité automatisés, un entrepôt PostgreSQL et un dashboard de KPI sous Metabase.

## Architecture

```mermaid
flowchart LR
    raw["9 CSV Kaggle<br/>data/raw"] --> bronze["Bronze<br/>Parquet brut"]
    bronze --> silver["Silver<br/>nettoyage PySpark"]
    silver --> quality{"Great Expectations<br/>contrôles qualité"}
    quality --> gold["Gold<br/>modèle en étoile"]
    gold --> postgres[("PostgreSQL 15<br/>Data Warehouse")]
    postgres --> metabase["Metabase<br/>KPI logistiques et ventes"]
    airflow["Airflow DAG"] -. orchestre .-> bronze
    airflow -. orchestre .-> silver
    airflow -. orchestre .-> quality
    airflow -. orchestre .-> gold
```

| Couche | Rôle |
|---|---|
| Bronze | Conversion des CSV en Parquet sans nettoyage métier. |
| Silver | Nettoyage, typage, déduplication déterministe et gestion des valeurs manquantes avec PySpark. |
| Qualité | Validation des tables Silver avec Great Expectations avant la construction de Gold. |
| Gold | Modèle en étoile PostgreSQL : `fact_order_items`, `dim_customer`, `dim_product`, `dim_seller`, `dim_date`. |
| BI | Questions SQL KPI et visualisations dans Metabase. |

Apache Airflow orchestre les étapes Bronze → Silver → Qualité → Gold. Le DAG prévoit des retries et une limite d’exécution par tâche. Bronze et Silver réécrivent leurs sorties Parquet. Gold charge d’abord des tables de staging, puis publie les cinq tables publiques dans une transaction PostgreSQL.

Le mode Spark local est privilégié par défaut avec `SPARK_MASTER_URL=local[1]`. Les variables `SPARK_SILVER_MASTER` et `SPARK_GOLD_MASTER` permettent des surcharges ciblées. Les services `spark-master` et `spark-worker` sont disponibles sous le profil Docker optionnel `cluster`.

## Stack technique

- Docker Compose
- Apache Spark / PySpark 3.5.8
- Apache Airflow 2.9.3
- PostgreSQL 15
- Great Expectations 1.25.0
- Metabase 0.50.36

## Structure du dépôt

```text
airflow/       DAG, image et dépendances Airflow
data/          Données sources et sorties Parquet non versionnées
docs/          Règles Silver, éléments de CV et stratégie ML
quality/       Contrôles Great Expectations
sql/           DDL Gold et requêtes KPI
src/           Modules Bronze, Silver, Gold et utilitaires Spark
spark/         Image du cluster Spark optionnel
tests/         Tests unitaires et tests de structure du DAG
```

## Prérequis

- Docker Desktop avec au moins 8 Go de mémoire disponibles pour l’ensemble des services.
- Python sur l’hôte pour générer la clé Fernet et exécuter les tests locaux.
- Java 11 ou 17 sur l’hôte pour PySpark en local.
- Les neuf fichiers Olist dans `data/raw/`. Ils sont téléchargeables depuis Kaggle et ne sont pas redistribués dans ce dépôt.

Fichiers attendus :

```text
olist_customers_dataset.csv
olist_geolocation_dataset.csv
olist_orders_dataset.csv
olist_order_items_dataset.csv
olist_order_payments_dataset.csv
olist_order_reviews_dataset.csv
olist_products_dataset.csv
olist_sellers_dataset.csv
product_category_name_translation.csv
```

## Configuration sous Windows / PowerShell

Depuis la racine du dépôt :

```powershell
Copy-Item .env.example .env
notepad .env
```

Les valeurs d’exemple de `.env` doivent être remplacées, notamment les mots de passe, les clés Airflow et `AIRFLOW_ADMIN_PASSWORD`. Le compte Airflow utilise `AIRFLOW_ADMIN_USER`.

Une clé Fernet peut être générée avec :

```powershell
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

La clé obtenue est renseignée dans `AIRFLOW_FERNET_KEY`. Le fichier `.env` contient des secrets et ne doit jamais être partagé ni versionné.

## Démarrage des services

```powershell
docker compose up -d --build
docker compose ps
```

Journaux du scheduler :

```powershell
docker compose logs -f airflow-scheduler
```

| Service | URL / port hôte | Connexion |
|---|---|---|
| Airflow | http://localhost:8085 | Identifiants `AIRFLOW_ADMIN_USER` et `AIRFLOW_ADMIN_PASSWORD` de `.env` |
| Spark Master UI | http://localhost:8081 | Profil `cluster` uniquement, sans authentification configurée |
| Spark Worker UI | http://localhost:8082 | Profil `cluster` uniquement, sans authentification configurée |
| Metabase | http://localhost:3000 | Compte administrateur créé lors de la première configuration |
| PostgreSQL Warehouse | `localhost:5433` | Identifiants PostgreSQL de `.env` |

Tous les ports publiés sont liés à `127.0.0.1`. Les identifiants fournis sont destinés au développement local.

Le service `airflow-init` applique les migrations et crée le compte administrateur uniquement s’il est absent. Cette initialisation est idempotente. La création d’un nouveau compte refuse un mot de passe absent ou égal à la valeur d’exemple. La modification de `AIRFLOW_ADMIN_PASSWORD` ne change pas le mot de passe d’un compte déjà créé.

Le cluster Spark optionnel s’active avec `SPARK_MASTER_URL=spark://spark-master:7077` dans `.env`, puis :

```powershell
docker compose --profile cluster up -d
```

## Exécution du pipeline

1. Activation du DAG `olist_lakehouse_pipeline` dans Airflow.
2. Déclenchement manuel du DAG.
3. Contrôle des tâches `bronze_ingestion`, `silver_cleaning`, `great_expectations_validation` et `gold_star_build`.

Exécution directe du contrôle qualité dans le conteneur Airflow :

```powershell
docker exec airflow-scheduler bash -lc "cd /opt/project && python -m quality.validate_silver"
```

## Tests

Installation des dépendances locales :

```powershell
python -m pip install -r requirements.txt
```

Tests Bronze, Silver, Gold et qualité sans dépendre d’Airflow :

```powershell
python -m pytest --ignore=tests/test_airflow_dag.py -q
```

La suite complète nécessite un environnement Airflow de développement avec `pytest`. Elle comprend les tests du DAG, des transformations Silver, du chargement Gold et des contrôles qualité.

Validation finale : **41 tests réussis**.

## Fiabilité du chargement Gold

1. Construction des cinq DataFrames Gold à partir des tables Silver.
2. Recréation du schéma `olist_staging` avec la structure des tables publiques.
3. Chargement Spark JDBC dans `olist_staging`.
4. Transaction PostgreSQL de remplacement des tables publiques.
5. Validation de la transaction après les cinq insertions.

Un échec de transformation ou de chargement laisse le dernier jeu Gold publié intact. Un échec pendant la publication provoque un rollback PostgreSQL. Le staging peut rester partiel après un échec, mais il est ignoré par Metabase et recréé à l’exécution suivante.

Le DDL utilise `CREATE TABLE IF NOT EXISTS`. Toute évolution de schéma d’une table existante doit donc être appliquée explicitement avant une nouvelle publication.

## Définitions des KPI

| Requête SQL | Visualisation | Définition |
|---|---|---|
| [`01_late_delivery_rate.sql`](sql/kpi/01_late_delivery_rate.sql) | Valeur | Part des articles livrés après la date estimée, parmi les articles livrés disposant des deux dates. |
| [`02_delivery_delay_by_state.sql`](sql/kpi/02_delivery_delay_by_state.sql) | Barres par État | Délai moyen entre l’achat et la livraison, en jours, pour les articles livrés. |
| [`03_revenue_by_category.sql`](sql/kpi/03_revenue_by_category.sql) | Barres par catégorie | Somme du prix des articles livrés, hors frais de livraison. |
| [`04_seller_performance.sql`](sql/kpi/04_seller_performance.sql) | Tableau | Ventes, chiffre d’affaires, note moyenne et taux de retard par vendeur. |
| [`05_review_by_lateness.sql`](sql/kpi/05_review_by_lateness.sql) | Barres groupées | Nombre et note moyenne des commandes livrées selon leur statut de retard. |

Les KPI de livraison, de ventes et de chiffre d’affaires sont calculés à la granularité des articles. Les statistiques d’avis sont calculées une seule fois par commande pour éviter le double comptage. Tous les KPI excluent les commandes dont le statut n’est pas `delivered`. Les taux de retard excluent également les lignes sans date de livraison ou sans date estimée.

Lorsqu’une commande possède plusieurs avis, Gold conserve le plus récent selon la date de création, puis la date de réponse. `review_id`, la note et le contenu canonique des champs retenus pour Gold départagent les égalités de façon reproductible.

## Résultats vérifiés

Exécution complète du DAG validée le 28 novembre 2026.

| Table Silver validée | Lignes |
|---|---:|
| customers | 99 441 |
| geolocation | 738 332 |
| order_items | 112 650 |
| order_payments | 103 886 |
| order_reviews | 99 224 |
| orders | 99 441 |
| products | 32 951 |
| sellers | 3 095 |
| product_category_name_translation | 71 |

| Table Gold publiée dans PostgreSQL | Lignes |
|---|---:|
| dim_customer | 99 441 |
| dim_product | 32 951 |
| dim_seller | 3 095 |
| dim_date | 715 |
| fact_order_items | 112 650 |

Les volumes des tables publiques et du staging sont identiques pour les cinq tables Gold. Les cinq requêtes KPI s’exécutent correctement sur PostgreSQL.

## Dashboard Metabase

La base PostgreSQL est ajoutée à Metabase avec les paramètres suivants :

- **Hôte** : `postgres-warehouse`
- **Port** : `5432`
- **Base, utilisateur, mot de passe** : valeurs `POSTGRES_WAREHOUSE_DB`, `POSTGRES_WAREHOUSE_USER` et `POSTGRES_WAREHOUSE_PASSWORD` de `.env`

Metabase et PostgreSQL partagent le réseau Docker Compose. Le port `5433` est réservé aux connexions depuis Windows.

Le volume Docker `metabase-data` conserve la base applicative H2 via `MB_DB_FILE=/metabase-data/metabase.db`. Une sauvegarde est recommandée avant toute migration de cette base.

Les questions SQL sont créées à partir des requêtes de [`sql/kpi/`](sql/kpi/) et réunies dans le dashboard **Olist – Logistique et ventes**.

Validation du dashboard : les cinq cartes sont chargées et les valeurs de la carte des avis correspondent aux requêtes SQL corrigées.

## Évolution prévue : Machine Learning

Je prévois d’ajouter un modèle de prédiction du risque de retard de livraison à partir des tables Silver. La stratégie définit la cible, les features disponibles avant expédition, une séparation chronologique des données, la comparaison de plusieurs modèles, le suivi avec MLflow et l’exposition de la prédiction avec FastAPI.

Le modèle, MLflow et l’API ne sont pas encore intégrés au pipeline actif. Le détail est disponible dans [`docs/ml_strategy.md`](docs/ml_strategy.md).

## Documentation complémentaire

- [`docs/silver_rules.md`](docs/silver_rules.md) : règles de nettoyage et de typage Silver.
- [`docs/ml_strategy.md`](docs/ml_strategy.md) : stratégie d’ajout du Machine Learning.
- [`docs/cv_bullets.md`](docs/cv_bullets.md) : formulations de CV fondées sur les résultats vérifiés.
