import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from outils import CHECKPOINTS, KAFKA, MASTER

parser = argparse.ArgumentParser()
parser.add_argument("--duree", default="5 minutes", help="taille de la fenetre")
parser.add_argument("--pas", default="1 minute", help="glissement de la fenetre")
args = parser.parse_args()

spark = (SparkSession.builder
         .appName("ex5-agregats")
         .master(MASTER)
         .config("spark.cores.max", "1")
         .config("spark.executor.memory", "1g")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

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
        .withWatermark("event_time", "10 minutes"))

alertes = (flux
           .withColumn("alerte_vent", F.col("wind_alert_level").isin("level_1", "level_2").cast("int"))
           .withColumn("alerte_chaleur", F.col("heat_alert_level").isin("level_1", "level_2").cast("int")))

fenetre = F.window("event_time", args.duree, args.pas)

par_fenetre = (alertes.groupBy(fenetre)
               .agg(F.count("*").alias("mesures"),
                    F.sum("alerte_vent").alias("alertes_vent"),
                    F.sum("alerte_chaleur").alias("alertes_chaleur"),
                    F.round(F.avg("temperature"), 2).alias("temp_moy"),
                    F.min("temperature").alias("temp_min"),
                    F.max("temperature").alias("temp_max")))

par_ville = (alertes.groupBy(fenetre, "country", "city")
             .agg(F.count("*").alias("mesures"),
                  (F.sum("alerte_vent") + F.sum("alerte_chaleur")).alias("total_alertes")))

par_pays = (alertes.groupBy(fenetre, "country")
            .agg((F.sum("alerte_vent") + F.sum("alerte_chaleur")).alias("total_alertes")))


def afficher(df, nom):
    return (df.writeStream.outputMode("update").format("console")
            .option("truncate", False).option("numRows", 50)
            .option("checkpointLocation", f"{CHECKPOINTS}/ex5_{nom}")
            .trigger(processingTime="30 seconds")
            .queryName(nom)
            .start())


afficher(par_fenetre, "par_fenetre")
afficher(par_ville, "par_ville")
afficher(par_pays, "par_pays")
spark.streams.awaitAnyTermination()
