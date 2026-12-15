import argparse
import json
from datetime import date

import requests
from kafka import KafkaProducer

from outils import KAFKA, creer_topic, geocoder

parser = argparse.ArgumentParser()
parser.add_argument("--ville", required=True)
parser.add_argument("--pays", required=True)
parser.add_argument("--annees", type=int, default=10)
args = parser.parse_args()

lat, lon, ville, pays = geocoder(args.ville, args.pays)

# les 10 dernieres annees completes
fin = date.today().year - 1
debut = fin - args.annees + 1
variables = ["temperature_2m_max", "temperature_2m_min", "temperature_2m_mean",
             "wind_speed_10m_max", "wind_speed_10m_mean", "wind_gusts_10m_max",
             "precipitation_sum", "weather_code"]

print(f"{ville} ({pays}) : {debut}-01-01 -> {fin}-12-31")
rep = requests.get(
    "https://archive-api.open-meteo.com/v1/archive",
    params={
        "latitude": lat, "longitude": lon,
        "start_date": f"{debut}-01-01", "end_date": f"{fin}-12-31",
        "daily": ",".join(variables),
        "wind_speed_unit": "ms",
        "timezone": "auto",
    },
    timeout=120,
).json()

if "daily" not in rep:
    # souvent la limite de l'API, il suffit de relancer un peu plus tard
    raise SystemExit(f"erreur API : {rep.get('reason', rep)}")
jours = rep["daily"]
creer_topic("weather_history_raw")
producer = KafkaProducer(
    bootstrap_servers=KAFKA,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(),
)

for i, jour in enumerate(jours["time"]):
    message = {"city": ville, "country": pays, "latitude": lat, "longitude": lon, "date": jour}
    for v in variables:
        message[v] = jours[v][i]
    producer.send("weather_history_raw", key=ville, value=message)

producer.flush()
print(f"{len(jours['time'])} jours envoyes dans weather_history_raw")
