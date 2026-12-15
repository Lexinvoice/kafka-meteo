from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from outils import HDFS, MASTER, chemin

spark = (SparkSession.builder
         .appName("ex11-profils")
         .master(MASTER)
         .config("spark.cores.max", "1")
         .config("spark.executor.memory", "1g")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

hist = spark.read.json(f"{HDFS}/hdfs-data/*/*/weather_history_raw/history.json")

# memes seuils que l'exercice 4 (vent en m/s)
jours = (hist
         .withColumn("month", F.month(F.to_date("date")))
         .withColumn("alerte_vent", (F.col("wind_speed_10m_max") >= 10).cast("int"))
         .withColumn("alerte_chaleur", (F.col("temperature_2m_max") >= 25).cast("int"))
         .withColumn("alerte", F.greatest("alerte_vent", "alerte_chaleur")))

profils = (jours.groupBy("country", "city", "month")
           .agg(F.round(F.avg("temperature_2m_mean"), 2).alias("temp_mean"),
                F.round(F.avg("wind_speed_10m_mean"), 2).alias("wind_mean"),
                F.round(F.avg("alerte_vent"), 3).alias("wind_alert_prob"),
                F.round(F.avg("alerte_chaleur"), 3).alias("heat_alert_prob"),
                F.round(F.avg("alerte"), 3).alias("alert_prob"),
                F.count("*").alias("nb_jours"))
           .orderBy("country", "city", "month"))
profils.cache()
profils.show(100)

for v in profils.select("country", "city").distinct().collect():
    dossier = chemin(v["country"], v["city"], "seasonal_profile")
    (profils.filter((F.col("country") == v["country"]) & (F.col("city") == v["city"]))
     .coalesce(1).write.mode("overwrite").json(HDFS + dossier))
    print("->", dossier)

spark.stop()
