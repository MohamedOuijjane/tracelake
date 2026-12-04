"""Run a Hudi table service on the existing Silver spans table."""

from __future__ import annotations

import argparse

from common.hudi import trino_table_options
from common.spark_session import get_spark

SPANS_PATH = "s3a://silver/spans"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("compact", "clean"))
    args = parser.parse_args()

    spark = get_spark(f"hudi_maintenance_{args.action}")
    try:
        table_options = trino_table_options(spark, SPANS_PATH, None)
        if not table_options:
            raise RuntimeError(f"Silver spans must exist at {SPANS_PATH} before maintenance")
        options = ",".join(f"{key}={value}" for key, value in table_options.items())

        if args.action == "compact":
            compaction_options = (
                f"{options},hoodie.compact.inline.max.delta.commits=1,hoodie.clean.automatic=false"
            )
            spark.sql(
                f"CALL run_compaction(op => 'schedule', path => '{SPANS_PATH}', "
                f"options => '{compaction_options}')"
            ).show(truncate=False)
            spark.sql(
                f"CALL run_compaction(op => 'run', path => '{SPANS_PATH}', "
                f"options => '{compaction_options}')"
            ).show(truncate=False)
            return

        # Hudi 1.0.2's run_clean takes a catalog table. Attach the existing path
        # to this session's in-memory catalog before calling the procedure.
        spark.sql(f"CREATE TABLE spans USING hudi LOCATION '{SPANS_PATH}'")
        spark.sql(
            "CALL run_clean(table => 'spans', clean_policy => 'KEEP_LATEST_COMMITS', "
            f"retain_commits => 24, trigger_max_commits => 1, options => '{options}')"
        ).show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
