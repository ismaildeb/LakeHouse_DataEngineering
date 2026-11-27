# Pipeline Lakehouse Olist

Le pipeline traite le jeu de données public Olist, composé de neuf fichiers CSV, selon une architecture médaillon Bronze/Silver/Gold.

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
| Silver | Nettoyage, typage, gestion des doublons et valeurs manquantes avec PySpark. |
| Qualité | Validation des tables Silver avec Great Expectations avant la construction de Gold. |
| Gold | Modèle en étoile PostgreSQL : `fact_order_items`, `dim_customer`, `dim_product`, `dim_seller`, `dim_date`. |
| BI | Questions SQL KPI et visualisations dans Metabase. |

Airflow orchestre les étapes Bronze → Silver → Qualité → Gold. Chaque étape du DAG est configurée avec des retries; les sorties de données sont remplacées lors d'une nouvelle exécution.

Le DAG lance PySpark en mode local (`local[1]`) dans les conteneurs Airflow. Les services `spark-master` et `spark-worker` sont définis dans Docker Compose, mais ne sont pas utilisés par les tâches actuelles; le traitement n'est donc pas distribué sur ce cluster.

## Stack technique

- Docker Compose
- Apache Spark / PySpark 3.5.8
- Apache Airflow 2.9.3
- PostgreSQL 15
- Great Expectations 1.25.0
- Metabase 0.50.36

## Prérequis

- Docker Desktop avec au moins 8 Go de mémoire disponibles pour l'ensemble des services.
- Python installé sur l'hôte pour générer la clé Fernet et lancer les tests locaux.
- Les neuf fichiers Olist placés dans `data/raw/`. Ils sont téléchargeables depuis Kaggle; ils ne sont pas redistribués dans ce dépôt.

Les fichiers attendus sont :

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

## Installation sous Windows / PowerShell

Depuis la racine du dépôt :

```powershell
Copy-Item .env.example .env
notepad .env
```

Remplace les valeurs d'exemple dans `.env`, notamment les mots de passe et les clés Airflow. Génère une clé Fernet avec :

```powershell
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Copie la clé obtenue dans `AIRFLOW_FERNET_KEY`. Ne partage pas et ne committe jamais `.env`.

Construis et démarre les services :

```powershell
docker compose up -d --build
docker compose ps
```

Pour suivre le scheduler :

```powershell
docker compose logs -f airflow-scheduler
```

Les services exposés sur l'hôte sont :

| Service | URL / port hôte | Connexion |
|---|---|---|
| Airflow | http://localhost:8085 | `admin` / `admin` en configuration de développement |
| Spark Master UI | http://localhost:8081 | Pas d'authentification configurée |
| Spark Worker UI | http://localhost:8082 | Pas d'authentification configurée |
| Metabase | http://localhost:3000 | Créer le compte administrateur lors de la première configuration |
| PostgreSQL Warehouse | `localhost:5433` | Identifiants définis dans `.env` |

Les identifiants Airflow fournis sont destinés au développement local seulement. Change-les avant toute exposition du service.

## Exécution et vérification

1. Ouvre Airflow à http://localhost:8085 et active le DAG `olist_lakehouse_pipeline`.
2. Déclenche le DAG depuis l'interface Airflow.
3. Vérifie que les tâches Bronze, Silver, Great Expectations et Gold terminent avec l'état `success`.
4. Les tests Great Expectations peuvent aussi être lancés directement dans le conteneur Airflow :

```powershell
docker exec airflow-scheduler bash -lc "cd /opt/project && python -m quality.validate_silver"
```

Pour exécuter les tests Great Expectations ciblés sur l'hôte, installe d'abord les dépendances locales (`python -m pip install -r requirements.txt`), puis lance :

```powershell
python -m pytest --noconftest tests/test_quality_validation.py -v
```

Ce test ciblé évite de charger la configuration globale PySpark des tests; l'image Airflow ne contient pas `pytest` par défaut.

## Résultats observés

Les nombres ci-dessous proviennent des validations exécutées dans les conteneurs du projet le 25 novembre 2026. Ce sont des nombres de lignes, pas des mesures de temps de traitement.

| Table Silver validée | Lignes |
|---|---:|
| customers | 99 441 |
| geolocation | 738 332 |
| order_items | 112 650 |
| order_payments | 103 886 |
| order_reviews | 101 885 |
| orders | 99 441 |
| products | 32 951 |
| sellers | 3 095 |
| product_category_name_translation | 71 |

| Table Gold chargée dans PostgreSQL | Lignes |
|---|---:|
| dim_customer | 99 441 |
| dim_product | 32 951 |
| dim_seller | 3 095 |
| dim_date | 715 |
| fact_order_items | 112 650 |

Les durées d'exécution et les valeurs agrégées des KPI ne sont pas indiquées, car elles n'ont pas été mesurées pour cette documentation.

## Dashboard Metabase

Au premier accès à Metabase, crée un compte administrateur. Ajoute ensuite une base PostgreSQL avec ces paramètres :

- **Hôte** : `postgres-warehouse`
- **Port** : `5432`
- **Base, utilisateur, mot de passe** : valeurs `POSTGRES_WAREHOUSE_DB`, `POSTGRES_WAREHOUSE_USER` et `POSTGRES_WAREHOUSE_PASSWORD` de `.env`

Metabase et PostgreSQL sont sur le réseau Docker Compose : utilise `postgres-warehouse:5432` dans Metabase. Le port `5433` est réservé aux connexions depuis Windows.

Le volume Docker `metabase-data` conserve la base applicative H2 via `MB_DB_FILE=/metabase-data/metabase.db`. Pour une installation existante créée avant ce réglage, sauvegarde puis migre la base avant de recréer Metabase :

```powershell
docker compose stop metabase
docker cp metabase:/metabase.db/metabase.db.mv.db ..\metabase-backup.mv.db
docker cp ..\metabase-backup.mv.db metabase:/metabase-data/metabase.db.mv.db
docker compose up -d metabase
```

L'image Metabase de ce projet s'exécute en root; aucun `chown` n'est nécessaire. Garde `metabase-backup.mv.db` tant que tu n'as pas vérifié que les questions et dashboards existants sont présents. Ne supprime pas le volume `metabase-data`.

Crée les questions SQL depuis l'éditeur Metabase en copiant les requêtes de [`sql/kpi/`](sql/kpi/), puis enregistre-les et ajoute-les à un tableau de bord nommé **Olist – Logistique et ventes** :

| Requête SQL | Visualisation conseillée | Définition |
|---|---|---|
| [`01_late_delivery_rate.sql`](sql/kpi/01_late_delivery_rate.sql) | Valeur / nombre | Part des articles livrés après la date estimée. |
| [`02_delivery_delay_by_state.sql`](sql/kpi/02_delivery_delay_by_state.sql) | Barres par État | Délai moyen entre l'achat et la livraison, en jours. |
| [`03_revenue_by_category.sql`](sql/kpi/03_revenue_by_category.sql) | Barres par catégorie | Somme du prix des articles, hors frais de livraison. |
| [`04_seller_performance.sql`](sql/kpi/04_seller_performance.sql) | Tableau | Ventes, chiffre d'affaires, notes et taux de retard par vendeur. |
| [`05_review_by_lateness.sql`](sql/kpi/05_review_by_lateness.sql) | Barres groupées | Note moyenne selon le statut de retard. |

Les KPI sont calculés à la granularité des lignes d'articles de `fact_order_items`. Une note liée à une commande peut donc contribuer à plusieurs lignes d'articles pour cette commande.
Lorsqu'une commande possède plusieurs avis, Gold conserve le plus récent selon la date de création, puis la date de réponse; `review_id`, la note et le contenu canonique de l'avis départagent les égalités de façon reproductible.

Captures du dashboard Metabase après sa configuration :

![Vue d'ensemble du dashboard Olist](docs/screenshots/olist-dashboard-overview.png)

![Détail des KPI du dashboard Olist](docs/screenshots/olist-dashboard-details.png)

## Projet et CV

Les règles de nettoyage sont décrites dans [`docs/silver_rules.md`](docs/silver_rules.md). Des formulations de CV, sans métriques non vérifiées, sont disponibles dans [`docs/cv_bullets.md`](docs/cv_bullets.md).
