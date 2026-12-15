from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from outils import CHECKPOINTS, KAFKA, MASTER, creer_topic

spark = (SparkSession.builder
         .appName("ex4-transformation")
         .master(MASTER)
         .config("spark.cores.max", "1")
         .config("spark.executor.memory", "1g")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([
    T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("time", T.StringType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("windspeed", T.DoubleType()),
    T.StructField("winddirection", T.DoubleType()),
    T.StructField("weathercode", T.IntegerType()),
    T.StructField("is_day", T.IntegerType()),
    T.StructField("sent_at", T.StringType()),
])

creer_topic("weather_transformed")

brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "weather_stream")
        .option("startingOffsets", "earliest")
        .load())

# on ignore les messages qui ne sont pas des mesures (ex : Hello Kafka)
meteo = (brut.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
         .select("m.*")
         .filter(F.col("temperature").isNotNull() & F.col("windspeed").isNotNull()))

vent = F.col("windspeed")
temp = F.col("temperature")

transforme = (meteo
              .withColumn("event_time", F.to_timestamp("sent_at"))
              .withColumn("windspeed", F.round(vent / 3.6, 2))  # km/h -> m/s
              .withColumn("wind_alert_level",
                          F.when(vent < 10, "level_0").when(vent <= 20, "level_1").otherwise("level_2"))
              .withColumn("heat_alert_level",
                          F.when(temp < 25, "level_0").when(temp <= 35, "level_1").otherwise("level_2"))
              .select("event_time", "city", "country", "latitude", "longitude", "temperature",
                      "windspeed", "winddirection", "weathercode", "is_day",
                      "wind_alert_level", "heat_alert_level"))

requete = (transforme
           .select(F.col("city").alias("key"), F.to_json(F.struct("*")).alias("value"))
           .writeStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("topic", "weather_transformed")
           .option("checkpointLocation", f"{CHECKPOINTS}/ex4")
           .start())

print("weather_stream -> weather_transformed en cours")
requete.awaitTermination()
