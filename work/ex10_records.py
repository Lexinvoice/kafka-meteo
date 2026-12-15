import json

from kafka import KafkaProducer
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from outils import HDFS, KAFKA, MASTER, chemin, client_hdfs, creer_topic, ecrire_json

spark = (SparkSession.builder
         .appName("ex10-records")
         .master(MASTER)
         .config("spark.cores.max", "1")
         .config("spark.executor.memory", "1g")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

hist = spark.read.json(f"{HDFS}/hdfs-data/*/*/weather_history_raw/history.json")
ville = ["country", "city"]

records = hist.groupBy(ville).agg(
    F.max_by("date", "temperature_2m_max").alias("jour_plus_chaud"),
    F.max("temperature_2m_max").alias("temp_max"),
    F.min_by("date", "temperature_2m_min").alias("jour_plus_froid"),
    F.min("temperature_2m_min").alias("temp_min"),
    F.max_by("date", "wind_gusts_10m_max").alias("jour_rafale_max"),
    F.max("wind_gusts_10m_max").alias("rafale_max_ms"),
)

# periode la plus pluvieuse : cumul sur 7 jours glissants
w7 = Window.partitionBy(ville).orderBy("date").rowsBetween(-6, 0)
pluie_7j = (hist.withColumn("cumul_7j", F.sum("precipitation_sum").over(w7))
            .withColumn("debut_7j", F.first("date").over(w7))
            .groupBy(ville)
            .agg(F.max_by("debut_7j", "cumul_7j").alias("pluie_7j_debut"),
                 F.max_by("date", "cumul_7j").alias("pluie_7j_fin"),
                 F.round(F.max("cumul_7j"), 1).alias("pluie_7j_mm")))

# et le mois le plus pluvieux
pluie_mois = (hist.groupBy(*ville, F.substring("date", 1, 7).alias("mois"))
              .agg(F.sum("precipitation_sum").alias("pluie"))
              .groupBy(ville)
              .agg(F.max_by("mois", "pluie").alias("mois_plus_pluvieux"),
                   F.round(F.max("pluie"), 1).alias("pluie_mois_mm")))

resultat = records.join(pluie_7j, ville).join(pluie_mois, ville)
resultat.show(truncate=False)

creer_topic("weather_records")
producer = KafkaProducer(
    bootstrap_servers=KAFKA,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(),
)
hdfs = client_hdfs()

for r in resultat.collect():
    record = r.asDict()
    producer.send("weather_records", key=record["city"], value=record)
    fichier = chemin(record["country"], record["city"], "weather_records", "records.json")
    ecrire_json(hdfs, fichier, [record])
    print("->", fichier)

producer.flush()
spark.stop()
