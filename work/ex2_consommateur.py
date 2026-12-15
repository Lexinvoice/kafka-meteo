import argparse
import json

from kafka import KafkaConsumer

from outils import KAFKA

parser = argparse.ArgumentParser()
parser.add_argument("topic")
parser.add_argument("--debut", action="store_true", help="relire le topic depuis le debut")
args = parser.parse_args()


def decoder(valeur):
    try:
        return json.loads(valeur)
    except ValueError:
        return valeur.decode(errors="replace")


consumer = KafkaConsumer(
    args.topic,
    bootstrap_servers=KAFKA,
    auto_offset_reset="earliest" if args.debut else "latest",
    value_deserializer=decoder,
)

print(f"lecture de {args.topic} (ctrl+c pour arreter)")
for m in consumer:
    cle = m.key.decode() if m.key else "-"
    print(f"[partition {m.partition} | offset {m.offset} | {cle}] {m.value}", flush=True)
