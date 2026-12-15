import argparse
import json
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

from outils import KAFKA, creer_topic, geocoder

# python current_weather.py 48.85 2.35
# python current_weather.py --ville Paris --pays France
parser = argparse.ArgumentParser()
parser.add_argument("latitude", type=float, nargs="?")
parser.add_argument("longitude", type=float, nargs="?")
parser.add_argument("--ville")
parser.add_argument("--pays")
parser.add_argument("--intervalle", type=int, default=60, help="secondes entre deux mesures")
parser.add_argument("--une-fois", action="store_true")
args = parser.parse_args()

if args.ville and args.pays:
    lat, lon, ville, pays = geocoder(args.ville, args.pays)
elif args.latitude is not None and args.longitude is not None:
    lat, lon = args.latitude, args.longitude
    ville = args.ville or f"{lat},{lon}"
    pays = args.pays or "inconnu"
else:
    parser.error("donner latitude longitude ou --ville et --pays")

creer_topic("weather_stream")
producer = KafkaProducer(
    bootstrap_servers=KAFKA,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(),
)
print(f"{ville} ({pays}) : {lat}, {lon}")

while True:
    try:
        meteo = requests.get(
            "https://api.open-meteo.com/v1/forecast",
            params={"latitude": lat, "longitude": lon, "current_weather": "true"},
            timeout=10,
        ).json()["current_weather"]

        message = {
            "city": ville,
            "country": pays,
            "latitude": lat,
            "longitude": lon,
            "time": meteo["time"],
            "temperature": meteo["temperature"],
            "windspeed": meteo["windspeed"],  # km/h
            "winddirection": meteo["winddirection"],
            "weathercode": meteo["weathercode"],
            "is_day": meteo["is_day"],
            "sent_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        producer.send("weather_stream", key=ville, value=message)
        producer.flush()
        print(message, flush=True)
    except requests.RequestException as e:
        print("erreur api :", e, flush=True)

    if args.une_fois:
        break
    time.sleep(args.intervalle)
