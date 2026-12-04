# Orchestration et tableaux de bord de TraceLake

Spark traite les traces et conserve les résultats dans MinIO sous forme de tables Apache Hudi. Trino expose les tables enregistrées dans le catalogue. Airflow orchestre les opérations périodiques et Grafana présente les indicateurs pour la surveillance et l'investigation.

## Orchestration avec Airflow

| DAG | Fonction | Résultat à montrer |
|---|---|---|
| `data_quality` | Vérifie l'unicité du couple `(trace_id, span_id)` dans Silver. | La tâche `silver_keys_unique` réussit sur des données sans doublon. |
| `daily_performance_report` | Résume les métriques RED de la date traitée par service. | Un CSV daté avec des lignes par service dans `gold/reports`. |
| `hudi_maintenance` | Compacte les spans Silver à 02 h UTC puis nettoie les anciennes versions selon la politique Hudi de rétention de 24 commits. | Une compaction terminée dans l'historique Hudi et la tâche de nettoyage au statut **Success**. |
| `model_retrain` | Lance chaque lundi à 03 h UTC un réentraînement KMeans avec l'historique RED des sept jours précédents. | Une version datée du modèle par service entraîné, dans `gold/models/red_kmeans_versions`. |

Le scheduler Airflow utilise la connexion Spark pour soumettre les jobs au cluster et la connexion MinIO pour accéder aux données. Pour le réentraînement, l'heure de la fenêtre d'apprentissage vient de l'exécution Airflow. Une relance de cette exécution écrit vers la même version datée. [Configuration Airflow](../airflow/README.md)

## Visualisation et alerte

**RED overview** affiche par service le nombre de requêtes par minute, le taux d'erreur et le p95. Le p95 est la durée en dessous de laquelle se situent environ 95 % des requêtes mesurées. La vue **Investigation** montre les appels entre services et la chronologie des anomalies. La vue **Reliability** résume les minutes signalées par service et le budget d'erreurs, qui indique la marge restante par rapport à un objectif de fiabilité. [Ticket des tableaux](https://github.com/MohamedOuijjane/tracelake/issues/40)

La règle Grafana lit les anomalies via Trino et compte, par service, les minutes distinctes signalées parmi les deux dernières minutes UTC terminées. Un service anormal deux minutes de suite déclenche une alerte le nommant. Le retour à des métriques normales permet à l'alerte de se résoudre après la sortie des anomalies de la fenêtre. [Ticket de l'alerte](https://github.com/MohamedOuijjane/tracelake/issues/41)

## Vérifications lors de la séance d'équipe

1. Vérifier dans Trino que les tables Silver et Gold utilisées par les DAG et Grafana contiennent les données de la démonstration. Confirmer les colonnes publiées pour `dependency_graph`, `anomalies` et `slo`.
2. Vérifier les quatre résultats Airflow du tableau ci-dessus. Pour les DAG Spark, utiliser un créneau où le worker peut prendre un job batch et où l'écriture Silver est à l'arrêt pour la maintenance.
3. Ouvrir les trois tableaux Grafana et comparer leurs valeurs aux résultats Trino sur la même période.
4. Activer la règle quand ses sources sont prêtes. Vérifier avec l'équipe que le scénario de dégradation nomme `payments` et que la notification de résolution arrive après la fin du scénario. [Démo de bout en bout](https://github.com/MohamedOuijjane/tracelake/issues/46)

La mesure serveur de `payments` et celle de l'appel réseau `orders → payments` viennent de spans différents. La démonstration utilise la mesure de l'appel pour montrer où le délai a été ajouté et le p95 d'`orders` pour montrer l'effet sur le traitement d'une commande. [Guide de démo](demo.md)
