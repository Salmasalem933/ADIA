"""ALS + re-classement par humeur -> gold/reco_par_mood et gold/metriques_modele.

VERSION D'INTEGRATION : elle permet au DAG dag_reentrainement_als de tourner de bout en bout.
L'Etudiante 3 peut la remplacer / l'enrichir (reglage CrossValidator, Precision@10, NDCG@10,
cold start...) tant que les tables Gold gardent les memes noms et colonnes.

Score final = score ALS normalise x (1 + alpha x correspondance_humeur)
correspondance_humeur = part des genres du film qui appartiennent a l'humeur.
"""
import argparse

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import COW, get_spark, hudi_read, hudi_write, mood_dataframe, new_run_id, now_epoch, write_metrics


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rank", type=int, default=10)
    ap.add_argument("--max-iter", type=int, default=10)
    ap.add_argument("--reg-param", type=float, default=0.1)
    ap.add_argument("--alpha", type=float, default=0.5)
    ap.add_argument("--candidates", type=int, default=100)
    ap.add_argument("--topk", type=int, default=10)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    spark = get_spark("MoodFlix-ALS-Gold")
    run_id, run_ts = new_run_id(), now_epoch()

    ratings = hudi_read(spark, "silver", "ratings").select("user_id", "movie_id", "rating", "timestamp").cache()
    movies = hudi_read(spark, "silver", "movies").select("movie_id", "title", "genres", "genres_list")

    def make_als():
        return ALS(userCol="user_id", itemCol="movie_id", ratingCol="rating", rank=args.rank,
                   maxIter=args.max_iter, regParam=args.reg_param, coldStartStrategy="drop", seed=args.seed)

    # ---- evaluation : decoupage TEMPOREL (anciennes notes -> train, recentes -> test)
    cut = ratings.approxQuantile("timestamp", [0.8], 0.001)[0]
    train, test = ratings.filter(F.col("timestamp") <= cut), ratings.filter(F.col("timestamp") > cut)
    n_train, n_test = train.count(), test.count()
    preds = make_als().fit(train).transform(test)
    rmse = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction").evaluate(preds)
    print(f"Train={n_train} Test={n_test} RMSE (split temporel) = {rmse:.4f}")

    # ---- modele final sur toutes les notes -> candidats
    model = make_als().fit(ratings)
    cands = (
        model.recommendForAllUsers(args.candidates)
        .select("user_id", F.explode("recommendations").alias("rec"))
        .select("user_id", F.col("rec.movie_id").alias("movie_id"), F.col("rec.rating").alias("als_score"))
        .join(ratings.select("user_id", "movie_id"), ["user_id", "movie_id"], "left_anti")  # deja vus
    )
    # normalisation min-max par utilisateur
    wu = Window.partitionBy("user_id")
    lo, hi = F.min("als_score").over(wu), F.max("als_score").over(wu)
    cands = cands.withColumn("als_norm", F.when(hi > lo, (F.col("als_score") - lo) / (hi - lo)).otherwise(F.lit(1.0)))

    # ---- re-classement par humeur (6 humeurs -> 6 listes par utilisateur)
    mood_df = mood_dataframe(spark)
    joined = cands.join(movies, "movie_id").crossJoin(F.broadcast(mood_df))
    n_genres = F.size("genres_list")
    match = F.when(n_genres > 0, F.size(F.array_intersect("genres_list", "mood_genres")) / n_genres).otherwise(F.lit(0.0))
    scored = joined.withColumn("mood_match", match).withColumn(
        "final_score", F.col("als_norm") * (1 + F.lit(args.alpha) * F.col("mood_match"))
    )
    wr = Window.partitionBy("user_id", "mood").orderBy(F.col("final_score").desc(), F.col("movie_id"))
    reco = (
        scored.withColumn("rank", F.row_number().over(wr).cast("int"))
        .filter(F.col("rank") <= args.topk)
        .withColumn("run_ts", F.lit(run_ts).cast("long"))
        .select("user_id", "mood", "rank", "movie_id", "title", "genres",
                F.round("als_score", 4).alias("als_score"), F.round("mood_match", 4).alias("mood_match"),
                F.round("final_score", 4).alias("final_score"), "run_ts")
    )
    # cle = (user_id, mood, rank) : chaque execution remplace les anciennes listes
    hudi_write(reco, "gold", "reco_par_mood", COW, "user_id,mood,rank", "run_ts")
    print("[OK] gold/reco_par_mood ecrit")
    reco.filter((F.col("user_id") == 1) & (F.col("mood") == "frisson")).orderBy("rank").show(10, truncate=False)

    write_metrics(spark, run_id, [
        ("als", "rmse", rmse), ("als", "n_train", n_train), ("als", "n_test", n_test),
        ("als", "rank", args.rank), ("als", "reg_param", args.reg_param),
        ("als", "max_iter", args.max_iter), ("als_mood", "alpha", args.alpha),
    ])
    print(f"[OK] gold/metriques_modele (run_id={run_id})")
    spark.stop()


if __name__ == "__main__":
    main()
