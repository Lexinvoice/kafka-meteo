import json

from kafka import KafkaProducer

from outils import KAFKA, creer_topic

creer_topic("weather_stream")

producer = KafkaProducer(bootstrap_servers=KAFKA, value_serializer=lambda v: json.dumps(v).encode())
producer.send("weather_stream", {"msg": "Hello Kafka"})
producer.flush()
print("message envoye dans weather_stream")
