"""A Silver run refused by the Hive Sync checks writes nothing, not even quarantine rows."""

import pytest
from jobs.silver_spans import run


def test_refused_metastore_writes_no_quarantine_rows(spark, tmp_path):
    bronze = tmp_path / "bronze"
    # One message that is not valid OTLP, so Silver would put a row in quarantine.
    spark.createDataFrame(
        [("2026-12-03", 10, '{"resourceSpans":[{"scopeSpans":[{"spans":[{"spanId":"a"}]}]}]}')],
        "date string, hour int, payload string",
    ).write.parquet(str(bronze))
    quarantine = tmp_path / "quarantine"
    with pytest.raises(ValueError, match="Hive Sync requires"):
        run(
            spark,
            str(bronze),
            str(tmp_path / "spans"),
            str(quarantine),
            hive_metastore_uri="thrift://unsupported-metastore:9083",
        )
    assert not quarantine.exists()
