# Règles de nettoyage Silver

## Principe général

Les données Bronze sont conservées sans transformation. La couche Silver
applique des conversions explicites, conserve les lignes valides et rejette
seulement les enregistrements dont une clé primaire requise est absente.
Le lecteur Bronze prend en charge les champs CSV entre guillemets qui couvrent
plusieurs lignes, notamment les commentaires d'avis Olist.

## Règles communes

- Suppression des espaces autour des valeurs textuelles.
- Conversion des chaînes composées uniquement d'espaces ou vides en `null`.
- Déduplication des clés primaires ou composites après typage. Pour une même clé, la ligne retenue est la première dans l'ordre croissant de toutes les colonnes, avec les valeurs `null` en dernier. Le résultat ne dépend donc pas de l'ordre de lecture ni du partitionnement Spark.
- Aucune suppression basée sur les montants, dates, notes ou valeurs optionnelles.

## Types

| Table | Clé | Conversions principales |
|---|---|---|
| customers | customer_id | Identifiants en chaîne |
| geolocation | zip + latitude + longitude + ville + état | Coordonnées en double |
| order_items | order_id + order_item_id | Nombre entier, prix et fret en double |
| order_payments | order_id + payment_sequential | Séquentiel et échéances en entier, valeur en double; échéances inférieures à `1` conservées comme `null` |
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

## Contrôles Great Expectations

- Chaque table doit contenir au moins une ligne; ses clés doivent être
  présentes et uniques (unicité composée pour les clés composites).
- Les coordonnées sont limitées à latitude `[-90, 90]` et longitude
  `[-180, 180]`.
- Les prix, frais de port, montants de paiement et dimensions produit ne
  peuvent pas être négatifs; les séquences et échéances de paiement commencent
  à `1`.
- Les notes d'avis doivent être comprises entre `1` et `5`.
- Les valeurs obligatoires des lignes de commande, paiements et avis ne peuvent
  pas être nulles; les références client, commande, produit et vendeur doivent
  exister dans leur table Silver de référence lorsqu'elles sont renseignées.
- Lorsqu'une date d'achat, de livraison ou estimée est présente, une date de
  livraison ou estimée ne peut pas précéder la date d'achat.
- Les valeurs nulles de champs métier facultatifs sont ignorées par les règles
  de plage et d'ordre des dates; les données invalides non nulles font échouer
  le contrôle qualité.
