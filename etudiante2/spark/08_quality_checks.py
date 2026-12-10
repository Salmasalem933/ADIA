"""Controles de qualite (Silver) + controle de la derniere metrique du modele.
Code de sortie 1 en cas d'echec -> la tache Airflow echoue -> alerte (callback du DAG).
"""
import json
import os
import sys

from pyspark.sql import functions as F

from common import REPORT_DIR, get_spark, hudi_read, hudi_table_exists, new_run_id, write_metrics

RMSE_MAX = float(os.getenv("RMSE_MAX", "1.0"))


def main():
    spark = get_spark("MoodFlix-Quality")
    run_id = new_run_id()
    r = hudi_read(spark, "silver", "ratings").select("user_id", "movie_id", "rating", "timestamp").cache()
    m = hudi_read(spark, "silver", "movies").select("movie_id", "title")

    n = r.count()
    nulls = r.filter(" OR ".join(f"{c} IS NULL" for c in r.columns)).count()
    dups = r.groupBy("user_id", "movie_id").count().filter("count > 1").count()
    out = r.filter((F.col("rating") < 0.5) | (F.col("rating") > 5.0)).count()
    m_nulls = m.filter("movie_id IS NULL OR title IS NULL").count()
    m_dups = m.groupBy("movie_id").count().filter("count > 1").count()
    orphans = r.select("movie_id").distinct().join(m.select("movie_id"), "movie_id", "left_anti").count()

    checks = {
        "ratings_non_vide": n > 0,
        "ratings_sans_valeur_manquante": nulls == 0,
        "ratings_sans_doublon": dups == 0,
        "ratings_dans_0.5_5": out == 0,
        "movies_sans_valeur_manquante": m_nulls == 0,
        "movies_sans_doublon": m_dups == 0,
    }
    warnings = []
    if orphans:
        warnings.append(f"{orphans} film(s) note(s) absents de silver/movies")

    # ---- controle du modele (derniere RMSE ecrite par 07_als_reco_gold.py)
    rmse = None
    if hudi_table_exists(spark, "gold", "metriques_modele"):
        rows = (hudi_read(spark, "gold", "metriques_modele")
                .filter((F.col("model") == "als") & (F.col("metric") == "rmse"))
                .orderBy(F.col("run_ts").desc()).limit(1).collect())
        if rows:
            rmse = rows[0]["value"]
            checks[f"rmse_<=_{RMSE_MAX}"] = bool(rmse == rmse and rmse <= RMSE_MAX)  # NaN -> False
    if rmse is None:
        warnings.append("aucune RMSE trouvee dans gold/metriques_modele (modele pas encore entraine)")

    passed = all(checks.values())
    stats = {"n_ratings": n, "n_nulls": nulls, "n_duplicates": dups, "n_out_of_range": out,
             "n_orphan_movies": orphans, "passed": 1 if passed else 0}
    write_metrics(spark, run_id, [("data_quality", k, v) for k, v in stats.items()])

    report = {"run_id": run_id, "passed": passed, "checks": checks, "stats": stats,
              "rmse": rmse, "warnings": warnings}
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    (REPORT_DIR / f"quality_{run_id}.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    spark.stop()
    if not passed:
        print("[ECHEC] Controle qualite non valide", file=sys.stderr)
        sys.exit(1)
    print("[OK] Tous les controles sont valides")


if __name__ == "__main__":
    main()
