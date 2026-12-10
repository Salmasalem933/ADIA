"""Silver ratings (Merge-on-Read).
Cle Hudi = (user_id, movie_id), champ de pre-combinaison = timestamp.
Le script est idempotent : le relancer ne cree jamais de doublon (upsert).
"""
import argparse
import os

from pyspark.sql import Window
from pyspark.sql import functions as F


from common import MOR, RATINGS_EXTRA, get_spark, hudi_write, read_source




def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["csv", "bronze"], default=os.getenv("SILVER_SOURCE", "csv"))
    ap.add_argument("--bronze-format", choices=["parquet", "json"], default="parquet")
    args = ap.parse_args()

    spark = get_spark("MoodFlix-Silver-Ratings")
    raw = read_source(spark, "ratings", "notes", args.source, args.bronze_format)

    # timestamp : accepte un entier (epoch secondes) ou une date texte (flux Kafka)
    ts = F.coalesce(F.col("timestamp").cast("long"), F.to_timestamp(F.col("timestamp")).cast("long"))

    clean = (
        raw.withColumn("timestamp", ts)
        .dropna(subset=["user_id", "movie_id", "rating", "timestamp"])
        .withColumn("user_id", F.col("user_id").cast("int"))
        .withColumn("movie_id", F.col("movie_id").cast("int"))
        .withColumn("rating", F.col("rating").cast("float"))
        .filter((F.col("rating") >= 0.5) & (F.col("rating") <= 5.0))
    )
    # doublons dans le lot : on garde la note la plus recente
    w = Window.partitionBy("user_id", "movie_id").orderBy(F.col("timestamp").desc())
    clean = (
        clean.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .drop("_rn")
        .select("user_id", "movie_id", "rating", "timestamp")
    )

    n_in, n_clean = raw.count(), clean.count()
    path = hudi_write(clean, "silver", "ratings", MOR, "user_id,movie_id", "timestamp", extra=RATINGS_EXTRA)
    print(f"[OK] silver/ratings ecrit : {path}")
    print(f"Lignes lues : {n_in} | lignes valides : {n_clean} | rejetees : {n_in - n_clean}")
    print("Nombre de notes dans Silver :", spark.read.format("hudi").load(path).count())
    spark.stop()


if __name__ == "__main__":
    main()
