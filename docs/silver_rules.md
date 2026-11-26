# Regles de nettoyage Silver

## Principe general

Les donnees Bronze sont conservees sans transformation. La couche Silver
applique des conversions explicites, conserve les lignes valides et rejette
seulement les enregistrements dont une cle primaire requise est absente.

## Regles communes

- Suppression des espaces autour des valeurs textuelles.
- Conversion des chaines composées uniquement d'espaces ou vides en `null`.
- Déduplication des clés primaires ou composites après typage.
- Aucune suppression basée sur les montants, dates, notes ou valeurs optionnelles.

## Types

| Table | Cle | Conversions principales |
|---|---|---|
| customers | customer_id | Identifiants en chaîne |
| geolocation | zip + latitude + longitude + ville + état | Coordonnées en double |
| order_items | order_id + order_item_id | Nombre entier, prix et fret en double |
| order_payments | order_id + payment_sequential | Séquentiel et échéances en entier, valeur en double |
| order_reviews | review_id + order_id | Score en entier, dates en timestamp |
| orders | order_id | Cinq colonnes temporelles en timestamp |
| products | product_id | Dimensions et poids en nombres, longueurs en entier |
| sellers | seller_id | Identifiants et localisation en chaîne |
| translation | product_category_name | Catégories en chaîne |

## Valeurs manquantes

- Les clés primaires manquantes sont supprimées.
- Les champs géographiques, métier ou temporels facultatifs restent à `null`.
- Les `null` issus d’une conversion invalide sont conservés afin d’être
  traçables et traités par les contrôles qualité.
