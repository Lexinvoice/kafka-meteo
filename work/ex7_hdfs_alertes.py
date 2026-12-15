import json
import time
from collections import defaultdict

from kafka import KafkaConsumer

from outils import KAFKA, chemin, client_hdfs, ecrire_json

consumer = KafkaConsumer(
    "weather_transformed",
    bootstrap_servers=KAFKA,
    group_id="hdfs-alertes",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda v: json.loads(v),
)
hdfs = client_hdfs()

# on regroupe les messages et on ecrit dans HDFS toutes les 10 secondes
attente = defaultdict(list)
derniere_ecriture = time.time()
print("weather_transformed -> /hdfs-data/{country}/{city}/alerts.json")

while True:
    for messages in consumer.poll(timeout_ms=1000).values():
        for m in messages:
            a = m.value
            attente[(a["country"], a["city"])].append(a)

    if attente and time.time() - derniere_ecriture > 10:
        for (pays, ville), lignes in attente.items():
            fichier = chemin(pays, ville, "alerts.json")
            ecrire_json(hdfs, fichier, lignes, ajouter=True)
            print(f"{len(lignes)} lignes -> {fichier}", flush=True)
        consumer.commit()
        attente.clear()
        derniere_ecriture = time.time()
