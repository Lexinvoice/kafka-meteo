import json
from collections import defaultdict

from kafka import KafkaConsumer

from outils import KAFKA, chemin, client_hdfs, ecrire_json

# relit tout le topic et reecrit un fichier par ville
consumer = KafkaConsumer(
    "weather_history_raw",
    bootstrap_servers=KAFKA,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    consumer_timeout_ms=10000,
    value_deserializer=lambda v: json.loads(v),
)

villes = defaultdict(dict)
for m in consumer:
    j = m.value
    villes[(j["country"], j["city"])][j["date"]] = j  # pas de doublon si une ville est envoyee 2 fois

hdfs = client_hdfs()
for (pays, ville), jours in villes.items():
    fichier = chemin(pays, ville, "weather_history_raw", "history.json")
    ecrire_json(hdfs, fichier, [jours[d] for d in sorted(jours)])
    print(f"{ville} : {len(jours)} jours -> {fichier}")
