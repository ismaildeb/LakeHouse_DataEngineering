# Stratégie d’ajout du Machine Learning

## Objectif

Je prévois d’étendre le projet avec un modèle de prédiction du risque de retard de livraison. Ce modèle est directement lié aux données Olist et aux KPI logistiques déjà présents dans le pipeline.

L’objectif est d’estimer la probabilité qu’une commande soit livrée après sa date de livraison estimée. Le point de prédiction retenu est la validation de la commande et du paiement, avant l’expédition. Ce cadrage permet d’utiliser le contenu de la commande, les vendeurs affectés et les informations de paiement tout en excluant les événements postérieurs à l’expédition.

Si le besoin évolue vers une prédiction dès la création de la commande, les variables de paiement, d’approbation et de vendeur devront être retirées ou remplacées par des informations disponibles à cet instant.

## Définition de la cible

La variable cible `late` est définie à partir des dates de commande et de livraison :

\[
late =
\begin{cases}
1 & \text{si } order\_delivered\_customer\_date > order\_estimated\_delivery\_date \\
0 & \text{sinon}
\end{cases}
\]

L’entraînement et l’évaluation utilisent uniquement les commandes :

- dont le statut final est `delivered` ;
- disposant de `order_delivered_customer_date` ;
- disposant de `order_estimated_delivery_date`.

Les commandes annulées, non livrées ou dépourvues de dates exploitables sont exclues du dataset supervisé. Elles ne sont pas assimilées à des livraisons à l’heure. Le statut final sert uniquement à constituer la population d’entraînement et ne devient jamais une variable explicative.

Le modèle est donc évalué sur des commandes effectivement livrées. Ses performances ne doivent pas être extrapolées aux commandes non livrées sans une évaluation distincte.

## Construction du dataset

Je prévois un dataset d’apprentissage supervisé contenant une ligne par `order_id`. Les tables Silver seront agrégées avant les jointures afin d’éviter la duplication des commandes.

| Table Silver | Informations utilisées |
|---|---|
| `orders` | Date d’achat, date d’approbation, date estimée et statut pour constituer la cible |
| `order_items` | Nombre d’articles, valeur des articles, frais de livraison et vendeurs |
| `customers` | État et localisation du client |
| `sellers` | Localisation des vendeurs |
| `products` | Catégories des produits |
| `order_payments` | Montants, types et échéances de paiement |

Les règles de construction incluront :

- une agrégation préalable de `order_items` et `order_payments` par `order_id` ;
- des jointures ManyToOne afin de préserver la granularité commande ;
- un contrôle d’unicité de `order_id` après assemblage ;
- la traçabilité du nombre de commandes exclues et de leurs motifs ;
- l’enregistrement de la date d’extraction et d’une empreinte du dataset.

L’organisation prévue du code est la suivante :

```text
src/ml/
├── __init__.py
├── build_dataset.py
├── feature_engineering.py
├── train.py
├── evaluate.py
└── predict.py
```

Des tests dédiés seront ajoutés pour la cible, les agrégations, les jointures et l’absence de fuite de données.

## Feature Engineering

Les variables seront figées au point de prédiction défini précédemment.

| Variable | Description |
|---|---|
| `order_value` | Somme des prix des articles et des frais de livraison |
| `freight_value` | Total des frais de livraison |
| `number_of_items` | Nombre d’articles de la commande |
| `number_of_sellers` | Nombre de vendeurs distincts |
| `is_multi_seller` | Indicateur de commande contenant plusieurs vendeurs |
| `payment_type` | Type du règlement de plus fort montant |
| `payment_installments` | Nombre d’échéances du règlement principal |
| `customer_state` | État du client |
| `seller_state` | État du vendeur principal, déterminé par la valeur des articles |
| `same_customer_seller_state` | Indicateur d’un état client et vendeur identique |
| `product_category` | Catégorie de l’article de plus forte valeur |
| `number_of_categories` | Nombre de catégories distinctes |
| `estimated_delivery_days` | Écart en jours entre l’achat et la livraison estimée |
| `approval_delay_hours` | Délai entre l’achat et l’approbation de la commande |
| `purchase_month` | Mois d’achat |
| `purchase_weekday` | Jour de la semaine d’achat |
| `purchase_hour` | Heure d’achat |

Pour les commandes multi-vendeurs, `seller_state` représente le vendeur ayant la plus forte valeur d’articles. Le nombre de vendeurs et un indicateur de commande multi-vendeurs complètent cette représentation. Une agrégation plus riche par vendeur pourra être étudiée dans une seconde itération.

### Prévention du Data Leakage

Les variables suivantes sont exclues des features :

- `order_delivered_customer_date` ;
- `late` et toute variable dérivée directement de la livraison réelle ;
- `review_score` et `review_creation_date` ;
- `order_status` final ;
- `order_id`, `customer_id` et autres identifiants utilisés comme clés ;
- toute date ou mesure postérieure au point de prédiction.

La date réelle de livraison sert exclusivement à fabriquer la cible. Le preprocessing est intégré dans un pipeline scikit-learn et ajusté uniquement sur le jeu d’entraînement.

## Préprocessing

Le preprocessing combinera :

- pour les variables numériques : imputation par la médiane et standardisation ;
- pour les variables catégorielles : imputation par la valeur la plus fréquente et encodage one-hot ;
- la gestion des catégories inconnues avec `handle_unknown="ignore"` ;
- la conservation de `late` en dehors des transformations.

Les mêmes règles de preprocessing seront appliquées à la validation, au test et aux futures prédictions.

## Séparation chronologique

Le dataset sera trié par `order_purchase_timestamp`, puis réparti en trois jeux successifs :

- 70 % des commandes les plus anciennes pour l’entraînement ;
- 15 % des commandes suivantes pour la validation ;
- 15 % des commandes les plus récentes pour le test.

Cette séparation reproduit une situation dans laquelle le modèle apprend sur le passé et prédit des commandes futures. Aucune commande ne peut apparaître dans deux jeux différents. Les seuils de décision et les hyperparamètres seront choisis sur la validation, puis évalués une seule fois sur le test.

## Modèles et évaluation

La progression retenue commence par un baseline de classe majoritaire, puis compare :

1. **Logistic Regression** : modèle de référence, rapide et interprétable.
2. **Random Forest** : modèle non linéaire adapté aux données tabulaires.
3. **XGBoost** : modèle avancé pour une comparaison supplémentaire.

Les modèles utiliseront des graines aléatoires fixes et une gestion du déséquilibre des classes. La classe `late=1` étant minoritaire, l’accuracy ne sera pas l’unique critère de sélection.

| Métrique | Usage |
|---|---|
| Precision | Mesurer la part de fausses alertes parmi les commandes prédites en retard |
| Recall | Mesurer la part de retards réels correctement détectés |
| F1-score | Équilibrer precision et recall |
| ROC-AUC | Mesurer le classement global des probabilités |
| PR-AUC | Évaluer la performance sur la classe minoritaire |
| Matrice de confusion | Examiner les faux positifs et les faux négatifs |

Le recall de la classe `late=1` est prioritaire, car l’objectif est de détecter un maximum de livraisons à risque. Le seuil de probabilité sera néanmoins choisi selon un arbitrage explicite entre alertes utiles et fausses alertes. Les résultats seront documentés à partir des expériences réellement exécutées, sans valeur estimée à l’avance.

| Modèle | F1-score | Recall `late=1` | ROC-AUC | PR-AUC |
|---|---:|---:|---:|---:|
| Classe majoritaire | À mesurer | À mesurer | À mesurer | À mesurer |
| Logistic Regression | À mesurer | À mesurer | À mesurer | À mesurer |
| Random Forest | À mesurer | À mesurer | À mesurer | À mesurer |
| XGBoost | À mesurer | À mesurer | À mesurer | À mesurer |

## Suivi des expériences avec MLflow

Je prévois d’utiliser MLflow pour enregistrer :

- le nom et la version du modèle ;
- les hyperparamètres ;
- les métriques du jeu de validation et du jeu de test ;
- la matrice de confusion et les courbes d’évaluation ;
- le pipeline de preprocessing et le modèle entraîné ;
- l’empreinte du dataset et les paramètres de la séparation chronologique.

Un modèle ne sera promu comme version de référence qu’après validation de ses métriques et de son comportement sur les données de test. Les artefacts seront versionnés afin de conserver un lien précis entre un dataset, une exécution et un modèle.

## Intégration dans Airflow

Le pipeline quotidien actuel reste inchangé :

```text
Bronze → Silver → Great Expectations → Gold → PostgreSQL
```

L’entraînement sera séparé du pipeline quotidien afin d’éviter un réentraînement systématique. Un DAG ML périodique exécutera les étapes suivantes :

```text
Construction du dataset → Entraînement → Évaluation → Enregistrement MLflow
```

La prédiction pourra être déclenchée à la demande par le service API ou par un DAG de scoring distinct. Le service chargera une version validée du modèle et conservera cette version entre deux entraînements.

## API de prédiction avec FastAPI

Je prévois une API FastAPI pour exposer le modèle. Elle recevra les informations disponibles au point de prédiction et retournera une probabilité de retard ainsi qu’un niveau de risque.

Exemple de requête :

```json
{
  "order_value": 250.0,
  "number_of_items": 3,
  "freight_value": 25.0,
  "customer_state": "SP",
  "seller_state": "RJ",
  "estimated_delivery_days": 20
}
```

Exemple de format de réponse :

```json
{
  "late_delivery_probability": 0.78,
  "risk_level": "HIGH"
}
```

La probabilité et le niveau de risque seront calculés par le modèle et des seuils configurés. L’API utilisera une validation stricte des entrées avec Pydantic, renverra des erreurs explicites pour les champs invalides et exposera un endpoint de santé.

Une interface Streamlit pourra compléter le service afin de tester des commandes et de visualiser les facteurs de risque. Les probabilités seront présentées comme une aide à la décision, et non comme une certitude.

## Tests et critères de validation

Les tests ajoutés couvriront :

- la définition de `late` et l’exclusion des commandes non exploitables ;
- l’unicité de `order_id` après agrégation ;
- l’absence de variables postérieures à la prédiction ;
- le respect de l’ordre chronologique des jeux ;
- l’ajustement du preprocessing uniquement sur l’entraînement ;
- la reproductibilité des entraînements ;
- le schéma d’entrée et le format de sortie de l’API ;
- le chargement d’une version validée du modèle.

Les critères de promotion seront définis avant la comparaison des modèles. Ils reposeront notamment sur le recall de la classe `late=1`, le F1-score, la PR-AUC et l’analyse des faux positifs.

## Ordre de réalisation

1. Construire le dataset commande et vérifier la cible et les agrégations.
2. Mettre en place la séparation chronologique et le baseline.
3. Comparer Logistic Regression, Random Forest et XGBoost.
4. Enregistrer les expériences et les artefacts avec MLflow.
5. Valider un modèle de référence et documenter ses limites.
6. Exposer la prédiction avec FastAPI.
7. Ajouter une interface Streamlit ou une visualisation Metabase.

Cette stratégie décrit une évolution prévue du projet. Le modèle ML, MLflow et l’API ne sont pas encore intégrés au pipeline actuel.
