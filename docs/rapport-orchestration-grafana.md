# Orchestration et tableaux de bord de TraceLake

TraceLake collecte les traces produites par les microservices de livraison. Spark transforme ces données et écrit les résultats dans des tables Apache Hudi stockées dans MinIO. Trino permet de lire les tables enregistrées dans le catalogue. Notre contribution porte sur la planification des traitements avec Airflow et sur leur restitution dans Grafana.

## Planification et contrôle des traitements

Airflow fixe l'ordre des opérations et rend visible l'état de chaque exécution. Le scheduler soumet les travaux de maintenance et d'entraînement au cluster Spark. Les connexions Airflow lui donnent les adresses et les accès nécessaires à Spark, Trino et MinIO. [Configuration Airflow](../airflow/README.md)

| DAG | Fonction | Résultat à montrer |
|---|---|---|
| `data_quality` | Vérifie l'unicité du couple `(trace_id, span_id)` dans Silver. | La tâche `silver_keys_unique` réussit sur des données sans doublon. |
| `daily_performance_report` | Résume les métriques RED de la date traitée par service. | Un CSV daté avec des lignes par service dans `gold/reports`. |
| `hudi_maintenance` | Compacte les spans Silver à 02 h UTC puis nettoie les anciennes versions selon la politique Hudi de rétention de 24 commits. | Une compaction terminée dans l'historique Hudi et la tâche de nettoyage au statut **Success**. |
| `model_retrain` | Lance chaque lundi à 03 h UTC un réentraînement KMeans avec l'historique RED des sept jours précédents. | Une version datée du modèle par service entraîné, dans `gold/models/red_kmeans_versions`. |

Le contrôle d'unicité repose sur le couple `(trace_id, span_id)`. Le premier identifiant relie les opérations d'une commande, le second identifie une opération dans cette trace. Le DAG échoue si Trino trouve deux lignes Silver avec le même couple. Le réentraînement, lui, utilise une fenêtre définie par la date d'exécution Airflow, ce qui permet de retrouver le même emplacement de sortie lors d'une relance.

## Surveillance et investigation dans Grafana

**RED overview** affiche par service le nombre de requêtes par minute, le taux d'erreur et le p95. Le p95 est la durée en dessous de laquelle se situent environ 95 % des requêtes mesurées. La vue **Investigation** montre les appels entre services et la chronologie des anomalies. La vue **Reliability** résume les minutes signalées par service et le budget d'erreurs, qui indique la marge restante par rapport à un objectif de fiabilité. [Ticket des tableaux](https://github.com/MohamedOuijjane/tracelake/issues/40)

Prenons une commande pour laquelle `orders` appelle `payments`. Le graphe des appels représente cette relation par une flèche. Le p95 d'`orders` permet de constater l'effet du délai sur le traitement des commandes. La durée du lien `orders → payments` aide à localiser le ralentissement entre les services. [Guide de démo](demo.md)

La règle d'alerte interroge Trino et compte, pour chaque service, les minutes signalées parmi les deux dernières minutes UTC terminées. Une détection sur les deux minutes déclenche un message qui nomme le service. À mesure que ces minutes sortent de la fenêtre, la condition cesse d'être satisfaite si le détecteur ne signale plus d'anomalies. La règle est provisionnée en pause pour permettre son activation lors de la validation collective. [Ticket de l'alerte](https://github.com/MohamedOuijjane/tracelake/issues/41)

## Protocole de validation

1. Vérifier dans Trino que les tables Silver et Gold utilisées par les DAG et Grafana contiennent les données de la démonstration. Confirmer les colonnes publiées pour `dependency_graph`, `anomalies` et `slo`.
2. Vérifier les quatre résultats Airflow du tableau ci-dessus. Pour les DAG Spark, utiliser un créneau où le worker peut prendre un job batch et où l'écriture Silver est à l'arrêt pour la maintenance.
3. Ouvrir les trois tableaux Grafana et comparer leurs valeurs aux résultats Trino sur la même période.
4. Activer la règle quand ses sources sont prêtes. Relever l'heure d'injection du ralentissement, l'heure de déclenchement de l'alerte et le service qu'elle désigne. Le critère de la démonstration est une alerte qui nomme `payments` en moins de trois minutes, avec un ralentissement visible dans Grafana. Vérifier ensuite la résolution de l'alerte après le rétablissement du service. [Démo de bout en bout](https://github.com/MohamedOuijjane/tracelake/issues/46)

Les résultats de cette validation seront reportés après la séance d'équipe, à partir des exécutions des DAG, des valeurs affichées dans Grafana et des heures relevées pendant le scénario.
