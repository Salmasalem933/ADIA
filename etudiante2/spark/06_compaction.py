"""Compaction des tables Hudi Merge-on-Read (fusion des fichiers log dans les fichiers de base)."""
import os

from common import LAKE_DIR, STORAGE_MODE, get_spark, table_path

MOR_TABLES = [("silver", "ratings")]


def print_timeline(zone, name):
    if STORAGE_MODE != "local":
        return
    hoodie = LAKE_DIR / zone / name / ".hoodie"
    if hoodie.exists():
        files = sorted(f for f in os.listdir(hoodie) if f.endswith((".commit", ".deltacommit", ".compaction.requested", ".compaction.inflight")))
        print(f"Timeline {zone}/{name} :")
        for f in files:
            print("   ", f)


def main():
    spark = get_spark("MoodFlix-Compaction")
    # Demo / tests : on compacte des qu'il y a au moins 1 deltacommit (defaut Hudi = 5)
    spark.conf.set("hoodie.compact.inline.max.delta.commits", os.getenv("COMPACT_MIN_DELTA_COMMITS", "1"))
    for zone, name in MOR_TABLES:
        path = table_path(zone, name)
        print(f"== Compaction {zone}/{name}")
        print_timeline(zone, name)
        for op in ("schedule", "run"):
            try:
                res = spark.sql(f"CALL run_compaction(op => '{op}', path => '{path}')").collect()
                print(f"   {op} -> {res}")
            except Exception as e:  # ex. "aucun plan de compaction" quand il n'y a rien a compacter
                print(f"   [INFO] {op} : {str(e).splitlines()[0]}")
        print_timeline(zone, name)
    spark.stop()


if __name__ == "__main__":
    main()
