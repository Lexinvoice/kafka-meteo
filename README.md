# TP Kafka - météo en temps réel

Kafka + Spark Structured Streaming + HDFS avec les données de l'API Open-Meteo.

## Lancer l'environnement

```bash
docker compose up -d --build
```

Si le build s'arrête avec `image "kafka-meteo/pyspark:latest": already exists` (les 3 services Spark construisent la même image), l'image est quand même créée : il suffit de relancer `docker compose up -d`.

| Service | Adresse |
|---|---|
| JupyterLab | http://localhost:8888 |
| Master Spark | http://localhost:8080 |
| HDFS | http://localhost:9870 |
| Frontend | http://localhost:8050 |

Tous les scripts sont dans `work/` et se lancent dans le conteneur `pyspark_notebook` :

```bash
docker exec -it pyspark_notebook bash
cd work
```

Les jobs Spark se connectent au master `spark://spark-master:7077`. Chaque job prend 1 cœur (`spark.cores.max=1`) et le worker en a 4 : les jobs en streaming (ex4, ex13) et les autres jobs peuvent tourner en même temps.

`outils.py` contient ce qui sert dans plusieurs scripts (adresses, création de topic, géocodage, écriture dans HDFS).

## Exercices

### 1. Topic et producteur simple

```bash
python ex1_producteur.py
```
Crée le topic `weather_stream` (3 partitions) et envoie `{"msg": "Hello Kafka"}`.

### 2. Consommateur

```bash
python ex2_consommateur.py weather_stream --debut
```
Le topic est passé en argument, `--debut` relit le topic depuis le début.

### 3 et 6. Producteur current_weather

```bash
python current_weather.py 48.85 2.35                     # latitude / longitude
python current_weather.py --ville Paris --pays France    # ville / pays (API geocoding)
./lancer_villes.sh 60                                    # 5 villes en arrière-plan, une mesure par minute
```
Chaque message contient `city` et `country`, et la clé Kafka est la ville (une ville reste toujours sur la même partition).

### 4. Transformation et alertes

```bash
spark-submit ex4_transformation.py
```
`weather_stream` → `weather_transformed`. Le vent arrive en km/h et il est converti en m/s. On ajoute `event_time`, `wind_alert_level` et `heat_alert_level`.

### 5. Agrégats sur fenêtre glissante

```bash
spark-submit ex5_agregats.py                                   # fenêtre de 5 min qui glisse toutes les minutes
spark-submit ex5_agregats.py --duree "1 minute" --pas "30 seconds"
```
Affiche dans la console, pour chaque fenêtre : les alertes vent et chaleur (level_1 ou level_2), la température moyenne, min et max, et le total d'alertes par ville et par pays.

### 7. Sauvegarde dans HDFS

```bash
python ex7_hdfs_alertes.py
```
Lit `weather_transformed` et ajoute les messages dans `/hdfs-data/{country}/{city}/alerts.json` (une ligne JSON par mesure, avec ses niveaux d'alerte).

### 8. Visualisation

Notebook `ex8_visualisation.ipynb` : température, vent, alertes par niveau et code météo le plus fréquent par pays.

### 9. Historique sur 10 ans

```bash
python ex9_historique.py --ville Paris --pays France     # API archive -> topic weather_history_raw
python ex9_historique_hdfs.py                            # topic -> /hdfs-data/{country}/{city}/weather_history_raw/history.json
```

### 10. Records

```bash
spark-submit ex10_records.py
```
Jour le plus chaud et le plus froid, plus forte rafale, 7 jours les plus pluvieux et mois le plus pluvieux. Les records sont envoyés dans le topic `weather_records` et dans `/hdfs-data/{country}/{city}/weather_records/records.json`.

### 11. Profils saisonniers

```bash
spark-submit ex11_profils.py
```
Par ville et par mois : température moyenne, vent moyen et probabilité d'alerte (vent, chaleur, les deux). Résultat dans `/hdfs-data/{country}/{city}/seasonal_profile/`.

### 12. Validation et enrichissement

```bash
spark-submit ex12_profils_enrichis.py
```
Vérifie les 12 mois, les valeurs manquantes et les valeurs irréalistes (température entre -50 et 60 °C, vent entre 0 et 60 m/s). Ajoute ensuite l'écart-type, le min, le max, la médiane, Q25 et Q75. Résultat dans `/hdfs-data/{country}/{city}/seasonal_profile_enriched/{year}/profile.json`, où `{year}` est la dernière année de l'historique.

### 13. Anomalies (batch vs speed)

```bash
spark-submit ex13_anomalies.py
```
Jointure du flux `weather_transformed` avec les profils enrichis sur `country, city, month` :
- température : écart de plus de 5 °C avec la moyenne du mois (`heat_wave` / `cold_wave`)
- vent : plus de moyenne + 2 écarts-types (`strong_wind`)
- alertes : alerte observée alors que sa probabilité historique est sous 10 % (`unusual_wind_alert` / `unusual_heat_alert`)

Les anomalies sont envoyées dans le topic `weather_anomalies` et dans `/hdfs-data/{country}/{city}/anomalies/{year}/{month}/anomalies.json`.

### 13 bis. Frontend

```bash
python frontend/app.py
```
http://localhost:8050 : temps réel, historique et records, profil saisonnier comparé aux mesures actuelles, anomalies, vue globale. La page se met à jour toutes les 30 secondes. On peut ouvrir un onglet direct avec l'adresse, par ex. http://localhost:8050/#profil.

Sur Mac le port 5000 est pris par AirPlay, c'est pour ça que le site est sur 8050.

## Ordre conseillé

```bash
python ex1_producteur.py
./lancer_villes.sh 60
nohup spark-submit ex4_transformation.py > logs/ex4.log 2>&1 &
nohup python ex7_hdfs_alertes.py > logs/ex7.log 2>&1 &

for v in "Paris France" "Lyon France" "Dakar Senegal" "Sydney Australie" "Reykjavik Islande"; do
  set -- $v; python ex9_historique.py --ville $1 --pays $2
done
python ex9_historique_hdfs.py
spark-submit ex10_records.py
spark-submit ex11_profils.py
spark-submit ex12_profils_enrichis.py

nohup spark-submit ex13_anomalies.py > logs/ex13.log 2>&1 &
python frontend/app.py
```
