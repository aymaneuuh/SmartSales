# SmartSales

Plateforme décisionnelle Big Data pour suivre les ventes en temps réel et prévoir les quantités vendues par produit.

## Démarrer sous Windows

Depuis la racine du projet, dans PowerShell 7, préparez les données. Le script utilise l’archive UCI `online+retail.zip` dans Téléchargements si elle existe. On peut aussi passer son chemin avec `-ArchivePath`. Sans copie locale, le script la télécharge depuis UCI.

```powershell
.\scripts\Prepare-Retail.ps1
```

Ouvrez Docker Desktop, attendez que son moteur Linux soit prêt, puis lancez Kafka et Kafka Connect.

```powershell
docker compose up -d --wait
docker compose logs connect
```

Ajoutez cinq transactions dans le fichier surveillé par Kafka Connect, puis vérifiez leur arrivée dans le topic.

```powershell
.\scripts\Replay-Retail.ps1 -MaxEvents 5 -IntervalMilliseconds 250
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic retail.sales.raw --from-beginning --max-messages 5 --timeout-ms 15000
```

Le script de rejeu reprend à la ligne suivante à chaque lancement. Kafka Connect conserve son offset de lecture dans `data/connect.offsets`. Chaque ligne possède un `event_id` stable pour permettre une déduplication au traitement.

## Données et architecture

[Online Retail (UCI)](https://archive.ics.uci.edu/dataset/352/online+retail) contient 541 909 lignes de factures. Les prix sont en livres sterling. Les quantités négatives et les annulations sont conservées à l’ingestion pour les distinguer des ventes dans les calculs. Le champ `CustomerID` est écarté dès la préparation.

| Source | Traitement |
| --- | --- |
| `data/history.jsonl` | Transactions antérieures au 1er décembre 2011, destinées à Spark batch |
| `data/stream-source.jsonl` | Transactions du 1er au 9 décembre 2011, source du rejeu |
| `data/sales-inbox.jsonl` | Fichier alimenté par le script de rejeu et suivi par Kafka Connect |
| `retail.sales.raw` | Topic Kafka lu par Spark Structured Streaming |

Le [cadrage](docs/cadrage.md) détaille la réconciliation Lambda, les indicateurs métier et la future évaluation ML.

## Charger la couche Bronze

Quand Kafka est démarré et qu’au moins une transaction apparaît dans le topic, lancez Spark depuis la racine du projet.

```powershell
docker compose run --rm spark
```

Le premier lancement télécharge l’image Spark et les bibliothèques Maven. Spark écrit l’historique dans `data/lakehouse/bronze/history` et les événements disponibles dans `data/lakehouse/bronze/kafka`. Pour le rejeu de test initial, le résultat attendu est de **516 384 lignes historiques** et de **8 événements Kafka**.

Les deux tables Delta conservent les messages JSON bruts et l’heure d’ingestion. Les événements Kafka gardent aussi leur position dans le topic. Le checkpoint dans `data/lakehouse/checkpoints/bronze-kafka` permet à Spark de reprendre sa lecture à la relance. Le chargement batch remplace son instantané historique.

Pour alimenter Bronze en continu, exécutez le mode `follow` et lancez le script de rejeu dans un autre terminal. Arrêtez le suivi avec Ctrl+C. En mode `check`, Spark affiche les compteurs des deux tables déjà créées.

```powershell
docker compose run --rm spark follow
docker compose run --rm --no-deps spark check
```

## Charger la couche Silver

Exécutez ce job lorsque les deux tables Bronze existent. La première exécution construit l’image avec Great Expectations.

```powershell
docker compose run --build --rm silver
```

Spark lit les deux tables Bronze, convertit les dates et les quantités, stocke les prix en décimal et déduplique par `event_id`. Les retours et annulations valides sont identifiés par `transaction_type`. La validation Great Expectations vérifie les champs requis, l’unicité des événements et les prix avant de publier la table.

La table Delta `data/lakehouse/silver/transactions` contient les lignes acceptées et les lignes mises en quarantaine avec leur motif. Pour les calculs métiers, utilisez les lignes où `quality_status = 'accepted'`. Les compteurs et résultats des contrôles sont enregistrés dans `data/lakehouse/quality/silver.json`.

## Calculer la couche Gold

Lorsque Silver est publiée, lancez Spark SQL depuis la racine du projet.

```powershell
docker compose run --rm gold
```

`data/lakehouse/gold/sales_cube` réconcilie les agrégats batch et Kafka. Les indicateurs incluent les unités vendues, les retours, le montant brut facturé et le montant net en livres sterling. Les annulations et retours réduisent le montant net. Les montants couvrent toutes les lignes commerciales acceptées, y compris les frais présents dans le jeu de données.

| `grouping_id` | Niveau du cube |
| --- | --- |
| 0 | Jour, produit, pays et source |
| 1 | Jour, produit et pays, toutes sources |
| 14 | Total par source |
| 15 | Total général |

`data/lakehouse/gold/demand_features` contient une ligne par produit et date pour préparer l’entraînement Spark MLlib. La cible est le nombre d’unités vendues à cette date. Les variables utilisent uniquement les jours qui la précèdent et le calendrier. Le calcul s’appuie sur l’historique batch des codes article à préfixe numérique de cinq chiffres. Le calendrier commence à la première vente de chaque article, attribue zéro aux jours sans vente et exige 28 jours précédents avant de produire la première ligne.

## Prévoir les quantités vendues

Une fois les deux tables Gold écrites, construisez l'image ML avec NumPy et lancez le job Spark MLlib.

```powershell
docker compose run --build --rm ml
```

Le modèle Random Forest apprend sur les dates antérieures aux 28 derniers jours de l'historique. Le test simule une prévision à un jour pour chacune de ces dates, avec les ventes observées jusqu'à la veille. Le job compare la MAE et la RMSE du modèle à celles de la moyenne des sept jours précédents. Les deux erreurs sont exprimées en unités vendues.

Le job réentraîne ensuite le modèle sur tout l'historique batch pour prévoir le lendemain de sa dernière date. Il affiche les résultats et publie deux tables Delta.

| Table | Contenu |
| --- | --- |
| `data/lakehouse/gold/demand_metrics` | Période de test, MAE et RMSE du modèle et de la moyenne mobile |
| `data/lakehouse/gold/demand_forecast` | Date, code produit et quantités estimées par le modèle et la moyenne mobile |

## Suivre les entraînements avec MLflow

Depuis la racine, démarrez le serveur puis relancez le job ML sur les tables Gold existantes.

```cmd
docker compose up -d --wait mlflow && docker compose run --build --rm -e MLFLOW_TRACKING_URI=http://mlflow:5000 ml
```

Ouvrez l’expérience **SmartSales - Prévision des ventes** dans [MLflow](http://localhost:5001). Chaque exécution enregistre les paramètres du Random Forest, les dates d’entraînement et de test, ainsi que la MAE et la RMSE du modèle et de la moyenne mobile.

Les artefacts `models/evaluation` et `models/forecast` contiennent les pipelines PySpark rechargeables avec `PipelineModel.load`. Le premier correspond aux scores du test. Le second a été réentraîné sur tout l’historique pour produire les prévisions. Les exécutions précédentes et leurs artefacts sont conservés dans le volume `mlflow-data`.

## Ouvrir les tableaux de bord Superset

Après un lancement réussi de Gold et ML, exécutez le script depuis la racine dans Windows PowerShell 5.1 ou PowerShell 7.

```powershell
.\scripts\Start-Dashboard.ps1
```

Le script démarre PostgreSQL, publie les tables et la vue de prévision, puis initialise Superset. Utilisez le compte `admin` et la valeur `SMARTSALES_BI_ADMIN_PASSWORD` générée dans `data/dashboard.env`.

- [Ventes](http://localhost:8088/superset/dashboard/smartsales-ventes/) pour consulter les indicateurs en tête de page, l'évolution mensuelle du chiffre d'affaires et les cinq premiers pays. Filtrez par période, pays ou référence produit pour explorer le détail.
- [Prévisions](http://localhost:8088/superset/dashboard/smartsales-previsions/) pour consulter la date simulée, les ventes estimées en articles et le classement des produits. Le filtre accepte le nom ou la référence. Les quantités affichées sont arrondies à l’article. Les scores de test se consultent dans [MLflow](http://localhost:5001).

`analytics.sales_daily` reprend le niveau `grouping_id = 1` du cube, soit une ligne par jour, produit et pays, toutes sources confondues. `analytics.demand_forecast` et `analytics.demand_metrics` reprennent les sorties ML. La vue `analytics.sales_forecast` associe chaque prévision au dernier nom relevé pour la référence lors d’une vente acceptée. Sur cette version, la date de prévision est le lendemain de la dernière date de l'historique batch.

Relancez le même script après une mise à jour de Gold ou de ML. Les trois tables sont remplacées dans une transaction PostgreSQL. Le script réutilise les identifiants et les tableaux de bord déjà créés. Superset utilise un compte de lecture pour accéder aux données de vente.

## Actualiser les ventes avec Airflow

Après la première initialisation du dashboard, démarrez Airflow depuis la racine du projet.

```cmd
docker compose --env-file .\data\dashboard.env up -d --build --wait airflow
```

Si Airflow a déjà démarré avec l’ancienne configuration et que Bronze signale `Permission denied` dans `/data/.spark-ivy`, alignez les droits de son volume avant de le relancer. Airflow utilise désormais le même identifiant utilisateur que Spark pour écrire dans les dossiers partagés.

```cmd
docker compose --env-file .\data\dashboard.env stop airflow && docker compose --env-file .\data\dashboard.env run --rm --no-deps --user 0:0 --entrypoint chown airflow -R 185:0 /opt/airflow && docker compose --env-file .\data\dashboard.env up -d --no-build --wait airflow
```

Ouvrez [Airflow](http://localhost:8082) et connectez-vous avec `admin`. Cette commande affiche le mot de passe Airflow généré au premier démarrage.

```cmd
docker compose --env-file .\data\dashboard.env exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Pour la démonstration, rejouez un nouveau lot dans Kafka.

```cmd
powershell -NoProfile -File .\scripts\Replay-Retail.ps1 -MaxEvents 50
```

Dans Airflow, ouvrez `smartsales_refresh` et cliquez sur **Trigger**. Le DAG exécute Bronze, Silver, Gold et la publication PostgreSQL dans cet ordre. Bronze reprend la lecture de Kafka à son dernier checkpoint. Les tables de prévisions et de scores publiées sont celles du dernier entraînement ML.

Quand les quatre tâches sont vertes, actualisez le [tableau Ventes](http://localhost:8088/superset/dashboard/smartsales-ventes/). Pour les premiers lots du rejeu, choisissez le 1er décembre 2011 dans le filtre de période.
