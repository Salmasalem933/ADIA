"""Demonstration de l'UPSERT : des utilisateurs modifient leur note (5 a 10 % des notes).
Hudi met a jour les lignes existantes (meme cle user_id + movie_id) : pas de doublon.
"""
import argparse
import time

from pyspark.sql import functions as F

from common import MOR, RATINGS_EXTRA, get_spark, hudi_read, hudi_write


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ratio", type=float, default=0.07, help="part de notes modifiees (0.05 a 0.10)")
    args = ap.parse_args()

    spark = get_spark("MoodFlix-Upsert-Demo")
    silver = hudi_read(spark, "silver", "ratings").select("user_id", "movie_id", "rating", "timestamp")
    n_before = silver.count()
    max_ts = silver.agg(F.max("timestamp")).first()[0]
    new_ts = max(int(time.time()), max_ts + 1)  # doit etre > ancien timestamp (pre-combinaison)

    # nouvelle note toujours differente et toujours dans [0.5 ; 5]
    new_rating = F.when(F.col("old_rating") >= 3.0, F.col("old_rating") - 1.0).otherwise(F.col("old_rating") + 1.0)
    modified = (
        silver.sample(withReplacement=False, fraction=args.ratio, seed=42)
        .withColumnRenamed("rating", "old_rating")
        .withColumn("rating", new_rating.cast("float"))
        .withColumn("timestamp", F.lit(new_ts).cast("long"))
        .select("user_id", "movie_id", "rating", "timestamp", "old_rating")
        .cache()
    )
    n_mod = modified.count()  # fige l'echantillon avant l'ecriture

    hudi_write(modified.drop("old_rating"), "silver", "ratings", MOR, "user_id,movie_id", "timestamp", extra=RATINGS_EXTRA)

    after = hudi_read(spark, "silver", "ratings")
    n_after = after.count()
    print(f"Notes avant : {n_before} | notes modifiees (upsert) : {n_mod} | notes apres : {n_after}")
    print("Pas de doublon cree :", "OUI" if n_after == n_before else "NON (probleme !)")

    check = (
        modified.select("user_id", "movie_id", "old_rating", F.col("rating").alias("new_rating"))
        .join(after.select("user_id", "movie_id", F.col("rating").alias("rating_in_hudi")), ["user_id", "movie_id"])
        .limit(8)
    )
    check.show()
    spark.stop()


if __name__ == "__main__":
    main()
