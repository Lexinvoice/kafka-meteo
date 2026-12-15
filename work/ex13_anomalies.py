from collections import defaultdict

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from outils import CHECKPOINTS, HDFS, KAFKA, MASTER, chemin, client_hdfs, creer_topic, ecrire_json

SEUIL_TEMP = 5        # degres d'ecart avec la moyenne du mois
SEUIL_ALERTE = 0.1    # une alerte est anormale si elle arrive moins de 10 % du temps ce mois-la

spark = (SparkSession.builder
         .appName("ex13-anomalies")
         .master(MASTER)
         .config("spark.cores.max", "1")
         .config("spark.executor.memory", "1g")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# batch : profils enrichis (on garde la version la plus recente de chaque ville)
profils = spark.read.json(f"{HDFS}/hdfs-data/*/*/seasonal_profile_enriched/*/profile.json")
derniere = Window.partitionBy("country", "city")
profils = (profils.withColumn("derniere", F.max("year").over(derniere))
           .filter(F.col("year") == F.col("derniere"))
           .select("country", "city", "month", "temp_mean", "wind_mean", "wind_std",
                   "wind_alert_prob", "heat_alert_prob"))
profils.cache()
print("profils charges :", profils.count(), "lignes")

# speed : flux temps reel
schema = T.StructType([
    T.StructField("event_time", T.TimestampType()),
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("windspeed", T.DoubleType()),
    T.StructField("wind_alert_level", T.StringType()),
    T.StructField("heat_alert_level", T.StringType()),
])

flux = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "weather_transformed")
        .option("startingOffsets", "earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
        .select("m.*")
        .withColumn("month", F.month("event_time")))

compare = flux.join(F.broadcast(profils), ["country", "city", "month"])


def ligne(variable, observe, attendu, anomalie, type_anomalie):
    return F.struct(F.lit(variable).alias("variable"),
                    F.round(observe.cast("double"), 2).alias("observed_value"),
                    F.round(attendu.cast("double"), 2).alias("expected_value"),
                    anomalie.alias("is_anomaly"),
                    type_anomalie.alias("anomaly_type"))


ecart = F.col("temperature") - F.col("temp_mean")
limite_vent = F.col("wind_mean") + 2 * F.col("wind_std")
alerte_vent = F.col("wind_alert_level") != "level_0"
alerte_chaleur = F.col("heat_alert_level") != "level_0"

tests = F.array(
    ligne("temperature", F.col("temperature"), F.col("temp_mean"),
          F.abs(ecart) > SEUIL_TEMP,
          F.when(ecart > 0, "heat_wave").otherwise("cold_wave")),
    ligne("windspeed", F.col("windspeed"), limite_vent,
          F.col("windspeed") > limite_vent,
          F.lit("strong_wind")),
    ligne("wind_alert", alerte_vent.cast("int"), F.col("wind_alert_prob"),
          alerte_vent & (F.col("wind_alert_prob") < SEUIL_ALERTE),
          F.lit("unusual_wind_alert")),
    ligne("heat_alert", alerte_chaleur.cast("int"), F.col("heat_alert_prob"),
          alerte_chaleur & (F.col("heat_alert_prob") < SEUIL_ALERTE),
          F.lit("unusual_heat_alert")),
)

anomalies = (compare
             .select("event_time", "city", "country", F.explode(tests).alias("t"))
             .select("city", "country",
                     F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_time"),
                     "t.*")
             .filter("is_anomaly"))

creer_topic("weather_anomalies")
hdfs = client_hdfs()


def publier(batch, numero):
    lignes = [r.asDict() for r in batch.collect()]
    if not lignes:
        return

    (batch.select(F.col("city").alias("key"), F.to_json(F.struct("*")).alias("value"))
     .write.format("kafka")
     .option("kafka.bootstrap.servers", KAFKA)
     .option("topic", "weather_anomalies")
     .save())

    fichiers = defaultdict(list)
    for a in lignes:
        annee, mois = a["event_time"][:4], a["event_time"][5:7]
        fichiers[chemin(a["country"], a["city"], "anomalies", annee, mois, "anomalies.json")].append(a)
    for fichier, contenu in fichiers.items():
        ecrire_json(hdfs, fichier, contenu, ajouter=True)

    print(f"batch {numero} : {len(lignes)} anomalies", flush=True)
    for a in lignes:
        print("  ", a, flush=True)


requete = (anomalies.writeStream
           .foreachBatch(publier)
           .option("checkpointLocation", f"{CHECKPOINTS}/ex13")
           .trigger(processingTime="30 seconds")
           .start())

print("weather_transformed + profils -> weather_anomalies")
requete.awaitTermination()
