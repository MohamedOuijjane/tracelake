# TraceLake sur une VM Azure

L'objectif de la répétition est de passer une commande, de voir les métriques RED, de vérifier les rapports Airflow, puis de provoquer et de résoudre une alerte. La VM exécute tout le projet avec Docker Compose. Le PC sert à envoyer le code et à ouvrir les interfaces.

## 1. Préparer la machine et le transfert

Pour cette répétition, je recommande Ubuntu Server 24.04 LTS x86-64, 4 vCPU, 32 Gio de RAM et un disque persistant de 128 Gio. Cette configuration laisse de la marge pour les images et les données. Tous les services dépendent de cette VM, qui reste un point unique de défaillance.

Dans le [portail Azure](https://portal.azure.com/), ouvrir **Machines virtuelles → Créer → Machine virtuelle Azure**. Choisir un groupe de ressources dédié à la démonstration. La taille [Standard_E4as_v5](https://learn.microsoft.com/fr-fr/azure/virtual-machines/sizes/memory-optimized/easv5-series) correspond aux ressources proposées. Avant de valider, vérifier le crédit disponible, le prix de la taille dans la région, le coût du disque et celui de l'adresse IP. Prévoir un [arrêt automatique](https://learn.microsoft.com/fr-fr/azure/virtual-machines/auto-shutdown-vm) après la répétition et vérifier le fuseau horaire. Choisir une clé SSH pour l'authentification et conserver le fichier `.pem` sur le PC.

Dans le [groupe de sécurité réseau Azure](https://learn.microsoft.com/fr-fr/azure/virtual-network/network-security-groups-overview), autoriser uniquement SSH sur le port TCP 22 depuis ton adresse IP publique pour les connexions entrantes depuis Internet. Garder les ports des applications privés. Les téléchargements sortants doivent fonctionner.

Sur Windows, placer l'archive dans Téléchargements et adapter les trois variables PowerShell. Garder la clé privée sur le PC. La première commande [SCP](https://learn.microsoft.com/en-us/azure/virtual-machines/copy-files-to-vm-using-scp) copie l'archive. La commande [SSH](https://man.openbsd.org/ssh.1) ouvre un terminal sur la VM et redirige les interfaces vers ton PC.

```powershell
$cle = "$HOME\Downloads\ma-cle.pem"
$archive = "$HOME\Downloads\tracelake-azure.tar.gz"
$vm = "azureuser@IP_PUBLIQUE"
scp -i $cle $archive "${vm}:~/"
ssh -i $cle -o ExitOnForwardFailure=yes -L 3000:127.0.0.1:3000 -L 8081:127.0.0.1:8081 -L 9001:127.0.0.1:9001 -L 8085:127.0.0.1:8085 -L 8082:127.0.0.1:8082 -L 8080:127.0.0.1:8080 $vm
```

Laisser cette fenêtre ouverte. Si un port local est occupé, remplacer le premier nombre de la redirection concernée et utiliser ce nouveau port dans le navigateur.

## 2. Installer les outils une seule fois sur Ubuntu

Exécuter les blocs suivants dans la VM. Pour une installation neuve, ces commandes utilisent le [dépôt officiel de Docker pour Ubuntu](https://docs.docker.com/engine/install/ubuntu/). Si Docker Engine avec Compose est déjà installé, passer directement aux vérifications.

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl make python3
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
sudo tee /etc/apt/sources.list.d/docker.sources >/dev/null <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: $(. /etc/os-release && echo "$VERSION_CODENAME")
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
```

Vérifier les outils, puis extraire l'archive dans un répertoire neuf. Le fichier privé `.env` sera créé sur cette machine. Conserver ce fichier tant que les volumes existent.

```bash
sudo docker compose version
make --version
python3 --version
df -h /
tar -xzf tracelake-azure.tar.gz
cd tracelake
make vm-env
sudo docker compose --profile demo config --quiet
```

Pour une deuxième séance sur la même VM, se reconnecter avec la commande SSH et faire `cd ~/tracelake`. Reprendre à l'étape 3 après un arrêt de la pile.

## 3. Lancer la simulation

Exécuter les commandes une par une. Attendre la fin de chacune et vérifier qu'elle a réussi. La première installation télécharge plusieurs images et les bibliothèques Spark.

```bash
sudo make up-full
sudo make ps
sudo make demo K6_DURATION=60m
sudo make order
sudo make bronze
```

La commande de test doit afficher une réponse avec `CONFIRMED`. k6 continue à créer du trafic pendant une heure à compter de son lancement. Attendre environ 30 à 60 secondes après le démarrage de Bronze, le temps que le premier fichier Parquet arrive dans MinIO.

```bash
sudo make loop
```

Si la commande indique que Bronze est vide, attendre 30 secondes et réessayer. Suivre les premiers cycles avec la commande ci-dessous. Elle lit les journaux sans interrompre le traitement.

```bash
sudo docker compose --profile full exec -T spark-master tail -n 25 /tmp/pipeline_loop.log
```

Après environ dix minutes de trafic traité, lancer les contrôles. Si les métriques sont trop récentes ou si la première publication est encore en cours, attendre un cycle puis réessayer.

```bash
sudo make demo-checks
```

Cette commande active et déclenche les deux DAGs utiles en direct. Vérifier leur résultat dans Airflow. La maintenance Hudi et le réentraînement restent en pause pendant la boucle Spark pour éviter les écritures simultanées et la concurrence sur les deux cœurs du worker.

## 4. Vérifier les résultats sur le PC

Retrouver les identifiants dans `.env` à l'aide de `less .env` dans le terminal privé de la VM. Quitter avec la touche **q**. Garder les mots de passe hors du partage d'écran.

| Interface | Résultat attendu |
|---|---|
| [Kafka UI](http://localhost:8085) | Le sujet `otel.traces` reçoit des messages. |
| [Spark](http://localhost:8080) | Les applications `bronze_ingest` et `pipeline_loop` sont actives. |
| [Trino](http://localhost:8082) | Les requêtes des tableaux Grafana apparaissent. |
| [Grafana](http://localhost:3000) | Dans **RED overview**, sélectionner les 30 dernières minutes. Vérifier les requêtes par minute, le taux d'erreur et la latence p95. |
| [Airflow](http://localhost:8081) | Dans **Grid**, les exécutions manuelles de `data_quality` et `daily_performance_report` passent à **Success**. |
| [MinIO](http://localhost:9001) | Dans le bucket `gold`, ouvrir `quality/` pour les sept contrôles et `reports/` pour le CSV daté en UTC. |

En cas de graphique vide, vérifier directement les données dans la VM.

```bash
sudo docker compose --profile full exec -T trino trino --execute "SELECT service, max(minute) AS latest, sum(request_count) AS requests FROM hudi.gold.red_metrics GROUP BY service"
sudo docker compose --profile full logs --tail=40 grafana airflow-scheduler
```

## 5. Montrer une alerte et sa résolution

1. Laisser environ 20 minutes de trafic normal pour établir une référence. Ouvrir **Grafana → Alerting → Alert rules → TraceLake service anomaly**. Au premier démarrage, **Error** peut apparaître avant la création des tables. Si cet état persiste, vérifier Trino et les cycles Spark.
2. Dans la VM, exécuter `sudo make chaos`. Le scénario F1 ralentit les appels vers `payments`. Observer le p95 de `orders` et `gateway`.
3. Attendre que Spark publie deux minutes consécutives anormales pour un même service, puis laisser Grafana évaluer la règle. Cela peut prendre plusieurs minutes. Comparer le service affecté à la cause indiquée par `root_cause` dans le journal de la boucle. L'alerte est visible dans Grafana. Aucun envoi externe n'est configuré.
4. Exécuter `sudo make heal` même si l'alerte n'est pas apparue. Attendre que les données normales remplacent les minutes anormales puis vérifier **Normal**. **No Data** ne confirme pas la résolution.

## 6. Montrer la prédiction de latence si elle fait partie de la soutenance

La prédiction est un traitement Spark distinct de la détection des anomalies. La boucle utilise déjà un cœur du worker et Bronze utilise l'autre. La commande ci-dessous exécute donc la prédiction dans un conteneur temporaire sur la même VM, avec Spark en mode local sur un seul cœur. Attendre la fin de l'incident et laisser le trafic tourner.

Vérifier que le service à montrer possède au moins 30 minutes RED avec un p95. Le modèle utilise cinq observations précédentes, au moins vingt exemples d'entraînement et cinq exemples pour mesurer ses erreurs.

```bash
sudo docker compose --profile full exec -T trino trino --execute "SELECT service, count(DISTINCT minute) AS minutes FROM hudi.gold.red_metrics WHERE p95_ms IS NOT NULL GROUP BY service"
```

Pour limiter la durée de la démo, lancer la prédiction du p95 seul. Attendre `predictions written` et vérifier le tableau des erreurs affiché dans le terminal. Lire les prévisions dans Trino.

```bash
sudo docker compose --profile full run --rm --no-deps -T \
  -e 'SPARK_MASTER_URL=local[1]' -e SPARK_LOCAL_IP=127.0.0.1 -e SPARK_DRIVER_MEMORY=1g \
  spark-master bash /opt/tracelake/spark/submit.sh predict_red_metrics --targets p95_ms
sudo docker compose --profile full exec -T trino trino --execute "SELECT service, forecast_minute, predicted_value, training_samples FROM hudi.gold.red_predictions WHERE metric = 'p95_ms' ORDER BY forecast_minute DESC LIMIT 10"
```

La prévision concerne la minute qui suit la dernière observation Gold. Le graphique RED de Grafana montre les valeurs réellement observées.

## 7. Terminer la séance

Pour arrêter les conteneurs en conservant les volumes, utiliser `sudo make down`. Éviter `make clean`, qui supprime les volumes. Dans Azure, arrêter la VM et vérifier l'état **Arrêtée (désallouée)**. Le calcul cesse alors d'être facturé. Le disque et certaines ressources réseau peuvent encore générer des frais. [États et facturation Azure](https://learn.microsoft.com/fr-fr/azure/virtual-machines/states-billing)
