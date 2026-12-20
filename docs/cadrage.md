# SmartSales — fiche de proposition

**Problème métier.** Un responsable des ventes veut suivre son chiffre d’affaires et anticiper les quantités vendues par produit pour ajuster ses commandes.

**Sources.** Le dataset Online Retail de l’UCI contient 541 909 lignes de transactions réelles. L’historique antérieur au 1er décembre 2011 est ingéré en batch. Les transactions du 1er au 9 décembre sont rejouées comme un flux par Kafka Connect. La démonstration simule l’arrivée des ventes à partir de données historiques. Le volume permet une démonstration locale et reste modeste face à un environnement de production.

**Architecture Lambda.** Le batch charge l’historique. Spark Structured Streaming traite les événements Kafka. Les deux parcours alimentent des tables Delta Lake Bronze (événements horodatés et source), Silver (types, validation Great Expectations et déduplication) et Gold (cube Spark SQL et variables ML). Pour la démonstration, le cube combine les agrégats de chaque parcours sur deux périodes disjointes. Une vente rejouée garde son identifiant et ne doit contribuer qu’une fois. Cette architecture demande de maintenir une logique métier cohérente dans les deux parcours.

**Prévision et indicateurs.** Spark MLlib prévoit les quantités vendues le lendemain pour les produits à historique suffisant, à partir des ventes passées et du calendrier. Le jeu d’évaluation est postérieur à l’entraînement. Le modèle sera comparé à la moyenne mobile sur sept jours avec la MAE et la RMSE. Le cube expose le chiffre d’affaires net après retours, les quantités vendues et les annulations par date, produit et pays. Superset présente les indicateurs et les prévisions. Grafana suit le débit et le retard d’ingestion.

**Gouvernance.** Le champ CustomerID est écarté avant ingestion. Les droits d’accès sont définis par rôle, et le catalogue documente les sources, les colonnes, les contrôles et les règles de conservation.

**Répartition du trinôme.** Les noms sont à renseigner. Membre 1, ingestion, lakehouse et qualité. Membre 2, Spark SQL et Spark MLlib. Membre 3, Airflow, MLflow, Superset, Grafana et gouvernance. La stack est prévue pour Docker Compose. Le cahier des charges demande la validation du sujet avant le développement complet.
