from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from outils import HDFS, MASTER, chemin, client_hdfs, ecrire_json

spark = (SparkSession.builder
         .appName("ex12-profils-enrichis")
         .master(MASTER)
         .config("spark.cores.max", "1")
         .config("spark.executor.memory", "1g")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

hist = (spark.read.json(f"{HDFS}/hdfs-data/*/*/weather_history_raw/history.json")
        .withColumn("month", F.month(F.to_date("date"))))
profils = spark.read.json(f"{HDFS}/hdfs-data/*/*/seasonal_profile")
ville = ["country", "city"]

print("== profil complet sur 12 mois ? ==")
(profils.groupBy(ville)
 .agg(F.countDistinct("month").alias("nb_mois"),
      F.sum(F.col("temp_mean").isNull().cast("int")).alias("temp_manquantes"),
      F.sum(F.col("wind_mean").isNull().cast("int")).alias("vent_manquant"))
 .withColumn("complet", (F.col("nb_mois") == 12) & (F.col("temp_manquantes") == 0) & (F.col("vent_manquant") == 0))
 .show(truncate=False))

print("== valeurs manquantes dans l'historique ==")
variables = ["temperature_2m_mean", "temperature_2m_min", "temperature_2m_max",
             "wind_speed_10m_mean", "wind_speed_10m_max"]
hist.groupBy(ville).agg(*[F.sum(F.col(v).isNull().cast("int")).alias(v) for v in variables]).show(truncate=False)

print("== valeurs irrealistes (temp hors -50/60 C, vent hors 0/60 m/s) ==")
temp_ok = F.col("temperature_2m_mean").between(-50, 60) & F.col("temperature_2m_min").between(-50, 60) \
    & F.col("temperature_2m_max").between(-50, 60)
vent_ok = F.col("wind_speed_10m_mean").between(0, 60) & F.col("wind_speed_10m_max").between(0, 60)
hist.groupBy(ville).agg(
    F.sum((~temp_ok).cast("int")).alias("temp_invalides"),
    F.sum((~vent_ok).cast("int")).alias("vent_invalides"),
).show(truncate=False)

valide = hist.filter(temp_ok & vent_ok)
t, v = F.col("temperature_2m_mean"), F.col("wind_speed_10m_mean")

enrichi = (valide.groupBy(*ville, "month")
           .agg(F.round(F.avg(t), 2).alias("temp_mean"),
                F.round(F.stddev(t), 2).alias("temp_std"),
                F.min("temperature_2m_min").alias("temp_min"),
                F.max("temperature_2m_max").alias("temp_max"),
                F.percentile_approx(t, [0.25, 0.5, 0.75], 10000).alias("tq"),
                F.round(F.avg(v), 2).alias("wind_mean"),
                F.round(F.stddev(v), 2).alias("wind_std"),
                F.min("wind_speed_10m_mean").alias("wind_min"),
                F.max("wind_speed_10m_max").alias("wind_max"),
                F.percentile_approx(v, [0.25, 0.5, 0.75], 10000).alias("wq"),
                F.round(F.avg((F.col("wind_speed_10m_max") >= 10).cast("int")), 3).alias("wind_alert_prob"),
                F.round(F.avg((F.col("temperature_2m_max") >= 25).cast("int")), 3).alias("heat_alert_prob"),
                F.max(F.year(F.to_date("date"))).alias("year"))
           .select("*",
                   F.col("tq")[0].alias("temp_q25"), F.col("tq")[1].alias("temp_median"), F.col("tq")[2].alias("temp_q75"),
                   F.col("wq")[0].alias("wind_q25"), F.col("wq")[1].alias("wind_median"), F.col("wq")[2].alias("wind_q75"))
           .drop("tq", "wq")
           .orderBy(*ville, "month"))

enrichi.show(100)

# {year} = derniere annee couverte par l'historique
hdfs = client_hdfs()
lignes = [r.asDict() for r in enrichi.collect()]
for pays, nom in sorted({(l["country"], l["city"]) for l in lignes}):
    profil = [l for l in lignes if l["country"] == pays and l["city"] == nom]
    annee = max(l["year"] for l in profil)
    fichier = chemin(pays, nom, "seasonal_profile_enriched", str(annee), "profile.json")
    ecrire_json(hdfs, fichier, profil)
    print("->", fichier)

spark.stop()
