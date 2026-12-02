# TraceLake — Rapport d’avancement de la partie Spark

**Ilyas Atbir · Branche `feat/spark-silver`**

Mon rôle est de transformer les traces des microservices en métriques de performance et d’utiliser les traces pour déterminer quel service est à l’origine d’un ralentissement. Lors du premier essai F1 en conditions réelles, la logique Spark a identifié `payments` en **66,1 secondes**.

## Du message Kafka aux métriques

- **Bronze** lit `otel.traces` en continu et conserve les messages OpenTelemetry bruts dans MinIO au format Parquet. Le checkpoint Spark permet de reprendre la lecture après un redémarrage.
- **Silver** transforme les messages en une ligne par span. Les spans invalides vont en quarantaine. Les spans valides sont dédupliqués par `(trace_id, span_id)` puis écrits dans Hudi avec un upsert.
- **Gold** calcule par service et par minute le nombre de requêtes, le taux d’erreur et les latences p50, p95 et p99. Les métriques s’appuient sur les spans `SERVER` pour compter les requêtes reçues.

Le test d’intégration a envoyé **20 messages dans Kafka**. Après deux exécutions de Silver sur les mêmes données, la table contenait **20 spans uniques**. Gold a écrit une ligne de métriques totalisant **20 requêtes**. [Jobs Spark](../spark/README.md)

## Détection et recherche de la cause

Le job d’anomalies entraîne un modèle **KMeans par service** et utilise un **z-score** comme méthode de comparaison. Les deux méthodes ont signalé un ralentissement simulé de `payments` dans Spark.

Pour F1, Toxiproxy ajoute le délai entre `orders` et `payments`. Le span `CLIENT` d’`orders` mesure l’attente supplémentaire. Le span `SERVER` de `payments` mesure le traitement du côté serveur. Le job Silver associe les deux spans par identifiant de trace et lien parent-enfant, ce qui permet d’attribuer le délai à l’appel `orders → payments`. Le job de recherche de cause compare les appels récents à une période de référence et donne la priorité aux services affectés les plus en aval. [Appels interservices](../spark/jobs/silver_service_calls.py) · [Recherche de cause](../spark/jobs/root_cause.py)

## Résultat du test F1 en conditions réelles

J’ai envoyé des commandes directement à `orders`, injecté **2 secondes de délai** avec Toxiproxy et exécuté la logique Spark de recherche de cause sur les nouvelles traces Bronze.

| Résultat | Mesure |
|---|---|
| Première cause identifiée | `payments` |
| Temps avant la première détection correcte | **66,1 secondes** |
| Objectif du sprint | Moins de 3 minutes, atteint sur cet essai |
| Précision | **66,7 %**, avec 2 alertes correctes et 1 fausse alerte sur `delivery` |
| Rappel | **100 %**, avec 1 incident testé et détecté |

Ces résultats portent sur un seul essai F1. La fausse alerte est apparue avant l’injection. Le délai a été supprimé et l’incident a été clôturé dans `incidents.csv`. [Évaluateur d’incidents](../spark/jobs/evaluate_incidents.py)

## Validation avec l’équipe

- Faire relire la branche `feat/spark-silver` et l’intégrer dans `develop`.
- Vérifier la publication des alertes KMeans et z-score dans Kafka et leur affichage dans Grafana.
- Rejouer F1 et effectuer le contrôle F5, qui augmente le trafic sans injecter de panne, pour mesurer les fausses alertes sur plusieurs essais.

Pour la démo, je présenterai le parcours Kafka → Bronze → Silver → Gold et la paire de spans `orders → payments` qui explique la détection du ralentissement.
