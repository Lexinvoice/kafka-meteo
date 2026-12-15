import json
import re
import unicodedata

import requests
from hdfs import InsecureClient
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

KAFKA = "kafka:9092"
MASTER = "spark://spark-master:7077"
HDFS = "hdfs://namenode:9000"
WEBHDFS = "http://namenode:9870"
CHECKPOINTS = "/home/jovyan/work/checkpoints"


def creer_topic(nom, partitions=3):
    admin = KafkaAdminClient(bootstrap_servers=KAFKA)
    try:
        admin.create_topics([NewTopic(nom, num_partitions=partitions, replication_factor=1)])
        print(f"topic {nom} cree")
    except TopicAlreadyExistsError:
        pass
    admin.close()


def sans_accents(texte):
    texte = unicodedata.normalize("NFKD", texte).encode("ascii", "ignore").decode()
    return re.sub(r"[^A-Za-z0-9]+", "_", texte).strip("_")


def chemin(pays, ville, *suite):
    # ex : chemin("Sénégal", "Dakar", "alerts.json") -> /hdfs-data/Senegal/Dakar/alerts.json
    return "/".join(["/hdfs-data", sans_accents(pays), sans_accents(ville), *suite])


def geocoder(ville, pays):
    rep = requests.get(
        "https://geocoding-api.open-meteo.com/v1/search",
        params={"name": ville, "count": 20, "language": "fr", "format": "json"},
        timeout=10,
    ).json()
    for r in rep.get("results", []):
        noms = {sans_accents(r.get("country", "")).lower(), r.get("country_code", "").lower()}
        if sans_accents(pays).lower() in noms:
            return r["latitude"], r["longitude"], r["name"], r["country"]
    raise SystemExit(f"ville introuvable : {ville} ({pays})")


def client_hdfs():
    return InsecureClient(WEBHDFS, user="root")


def ecrire_json(client, fichier, lignes, ajouter=False):
    # une ligne JSON par enregistrement
    texte = "".join(json.dumps(l, ensure_ascii=False) + "\n" for l in lignes)
    if ajouter and client.status(fichier, strict=False) is not None:
        client.write(fichier, texte, encoding="utf-8", append=True)
    else:
        client.write(fichier, texte, encoding="utf-8", overwrite=True, replication=1)


def lire_json(client, fichier):
    if client.status(fichier, strict=False) is None:
        return []
    with client.read(fichier, encoding="utf-8") as f:
        return [json.loads(l) for l in f.read().splitlines() if l.strip()]
