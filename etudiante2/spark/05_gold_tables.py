"""Tables Gold ecrites dans Hudi : films_populaires (moyenne bayesienne) et stats_genres.
(reco_par_mood : 07_als_reco_gold.py | metriques_modele : 07 et 08 | reco_servies : Etudiante 3)
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import COW, MIN_RATINGS, get_spark, hudi_read, hudi_write, now_epoch


def main():
    spark = get_spark("MoodFlix-Gold-Tables")
    ratings = hudi_read(spark, "silver", "ratings").select("user_id", "movie_id", "rating")
    movies = hudi_read(spark, "silver", "movies").select("movie_id", "title", "genres", "genres_list", "year")
    ts = F.lit(now_epoch()).cast("long")

    # ---- films_populaires : score = v/(v+m)*R + m/(v+m)*C
    c_mean = ratings.agg(F.avg("rating")).first()[0]
    m = MIN_RATINGS
    stats = ratings.groupBy("movie_id").agg(F.count("*").alias("nb_ratings"), F.avg("rating").alias("avg_rating"))
    bayes = (F.col("nb_ratings") / (F.col("nb_ratings") + m)) * F.col("avg_rating") + (
        m / (F.col("nb_ratings") + m)
    ) * F.lit(c_mean)
    popular = (
        stats.filter(F.col("nb_ratings") >= m)
        .withColumn("bayes_score", F.round(bayes, 4))
        .withColumn("avg_rating", F.round("avg_rating", 4))
        .join(movies.select("movie_id", "title", "genres", "year"), "movie_id")
        .withColumn("popularity_rank", F.row_number().over(Window.orderBy(F.col("bayes_score").desc(), F.col("movie_id"))))
        .withColumn("updated_at", ts)
        .select("movie_id", "title", "genres", "year", "nb_ratings", "avg_rating", "bayes_score", "popularity_rank", "updated_at")
    )
    hudi_write(popular, "gold", "films_populaires", COW, "movie_id", "updated_at")
    print(f"[OK] gold/films_populaires (moyenne globale C={c_mean:.3f}, m={m})")
    popular.orderBy("popularity_rank").show(10, truncate=False)

    # ---- stats_genres
    exploded = movies.select("movie_id", F.explode("genres_list").alias("genre"))
    genres = (
        exploded.join(ratings, "movie_id")
        .groupBy("genre")
        .agg(
            F.count("*").alias("nb_ratings"),
            F.round(F.avg("rating"), 4).alias("avg_rating"),
            F.countDistinct("movie_id").alias("nb_movies"),
        )
        .withColumn("updated_at", ts)
    )
    hudi_write(genres, "gold", "stats_genres", COW, "genre", "updated_at")
    print("[OK] gold/stats_genres")
    genres.orderBy(F.col("nb_ratings").desc()).show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
