import os
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg

# --- 1. CONFIGURATION ---
scala_version = '2.12'
spark_version = pyspark.__version__
# On ajoute le driver PostgreSQL aux packages
packages = [
    f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}",
    "org.postgresql:postgresql:42.6.0" # <--- NOUVEAU : Driver Postgres
]

print(f"⏳ Démarrage de Spark {spark_version} avec Postgres...")

spark = SparkSession.builder \
    .appName("CryptoStreamProcessor") \
    .master("local[*]") \
    .config("spark.jars.packages", ",".join(packages)) \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# --- 2. LECTURE KAFKA ---
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "crypto-prices") \
    .option("startingOffsets", "latest") \
    .load()

# --- 3. TRANSFORMATION ---
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
schema = StructType([
    StructField("id", StringType()),
    StructField("priceUsd", DoubleType()),
    StructField("timestamp", LongType())
])

parsed_df = kafka_df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp_ts", col("timestamp").cast("timestamp"))

# --- 4. CALCUL ---
windowed_avg = parsed_df \
    .groupBy(window(col("timestamp_ts"), "10 seconds")) \
    .agg(avg("priceUsd").alias("average_price"))

# Aplatir la structure pour SQL (Postgres n'aime pas les objets imbriqués)
final_df = windowed_avg.select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("average_price")
)

# --- 5. ECRITURE DANS POSTGRES (Fonction foreachBatch) ---
# Spark Streaming écrit par "micro-batch". On définit une fonction pour écrire chaque batch.
def write_to_postgres(df, epoch_id):
    df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://localhost:5432/crypto_db") \
        .option("driver", "org.postgresql.Driver") \
        .option("dbtable", "bitcoin_avg") \
        .option("user", "user") \
        .option("password", "password") \
        .mode("append") \
        .save()
    print(f"✅ Batch {epoch_id} écrit en base !")

print("🚀 Streaming vers base de données lancé...")

query = final_df.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_postgres) \
    .start()

query.awaitTermination()