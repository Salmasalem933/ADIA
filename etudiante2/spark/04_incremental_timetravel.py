"""Demonstration : requete incrementale + time travel (historique) + read-optimized.
A lancer apres 02_silver_ratings.py puis 03_upsert_demo.py.
"""
from pyspark.sql import functions as F

from common import get_spark, table_path


def main():
    spark = get_spark("MoodFlix-Incremental-TimeTravel")
    path = table_path("silver", "ratings")

    snap = spark.read.format("hudi").load(path)
    commits = sorted(r[0] for r in snap.select("_hoodie_commit_time").distinct().collect())
    print("Instants (commits) presents dans la table :", commits)
    if len(commits) < 2:
        print("[!] Un seul commit : lancez d'abord 03_upsert_demo.py")
        spark.stop()
        return
    first = commits[0]

    # 1) REQUETE INCREMENTALE : uniquement les lignes changees apres le 1er commit
    inc = (
        spark.read.format("hudi")
        .option("hoodie.datasource.query.type", "incremental")
        .option("hoodie.datasource.read.begin.instanttime", first)
        .load(path)
    )
    print(f"\n[1] Requete incrementale apres {first} : {inc.count()} notes modifiees")
    inc.select("_hoodie_commit_time", "user_id", "movie_id", "rating", "timestamp").show(5)

    # 2) TIME TRAVEL : meme cle, valeur AVANT et APRES
    key = inc.select("user_id", "movie_id").limit(1).collect()[0]
    cond = (F.col("user_id") == key["user_id"]) & (F.col("movie_id") == key["movie_id"])
    print(f"[2] Time travel pour user_id={key['user_id']}, movie_id={key['movie_id']}")
    old = spark.read.format("hudi").option("as.of.instant", first).load(path).filter(cond)
    print("    Etat au 1er commit (ancienne note) :")
    old.select("_hoodie_commit_time", "rating", "timestamp").show()
    print("    Etat actuel (note modifiee) :")
    snap.filter(cond).select("_hoodie_commit_time", "rating", "timestamp").show()

    # 3) READ-OPTIMIZED (MoR) : ne lit que les fichiers de base -> ancienne valeur tant
    #    que la compaction n'a pas ete executee
    ro = spark.read.format("hudi").option("hoodie.datasource.query.type", "read_optimized").load(path).filter(cond)
    print("[3] Vue read_optimized (avant compaction = ancienne valeur) :")
    ro.select("_hoodie_commit_time", "rating").show()
    spark.stop()


if __name__ == "__main__":
    main()
