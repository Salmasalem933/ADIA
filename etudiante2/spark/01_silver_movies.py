"""Silver movies (Copy-on-Write) : films nettoyes, avec la liste des genres separee."""
import argparse
import os

from pyspark.sql import functions as F

from common import COW, get_spark, hudi_write, now_epoch, read_source


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["csv", "bronze"], default=os.getenv("SILVER_SOURCE", "csv"))
    ap.add_argument("--bronze-format", choices=["parquet", "json"], default="parquet")
    args = ap.parse_args()

    spark = get_spark("MoodFlix-Silver-Movies")
    raw = read_source(spark, "movies", "movies", args.source, args.bronze_format)

    year = F.regexp_extract("title", r"\((\d{4})\)\s*$", 1)
    movies = (
        raw.dropna(subset=["movie_id", "title"])
        .dropDuplicates(["movie_id"])
        .withColumn("movie_id", F.col("movie_id").cast("int"))
        .withColumn("genres", F.coalesce(F.col("genres"), F.lit("(no genres listed)")))
        .withColumn(
            "genres_list",
            F.when(F.col("genres") == "(no genres listed)", F.array().cast("array<string>"))
            .otherwise(F.split(F.col("genres"), r"\|")),
        )
        .withColumn("year", F.when(year != "", year.cast("int")))
        .withColumn("updated_at", F.lit(now_epoch()).cast("long"))
        .select("movie_id", "title", "genres", "genres_list", "year", "updated_at")
    )

    path = hudi_write(movies, "silver", "movies", COW, "movie_id", "updated_at")
    print(f"[OK] silver/movies ecrit : {path}")
    print("Nombre de films dans Silver :", spark.read.format("hudi").load(path).count())
    spark.stop()


if __name__ == "__main__":
    main()
