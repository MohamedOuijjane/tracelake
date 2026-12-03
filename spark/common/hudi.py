"""Hudi data source options for Trino reads and Hive Metastore registration."""

from pyspark.sql import SparkSession

# Trino 470 supports Hudi timeline layout 1. Hudi table version 6 uses layout 1.
TRINO_HUDI_TABLE_VERSION = 6
TRINO_MAX_TIMELINE_LAYOUT = 1


def trino_table_options(
    spark: SparkSession, output: str, metastore_uri: str | None
) -> dict[str, str]:
    """Preserve existing table formats and create Trino-compatible synced tables."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    base_path = jvm.org.apache.hadoop.fs.Path(output)
    metadata_path = jvm.org.apache.hadoop.fs.Path(base_path, ".hoodie")
    if base_path.getFileSystem(conf).exists(metadata_path):
        hudi = jvm.org.apache.hudi
        storage_conf = hudi.storage.hadoop.HadoopStorageConfiguration(conf)
        table = (
            hudi.common.table.HoodieTableMetaClient.builder()
            .setConf(storage_conf)
            .setBasePath(output)
            .build()
        )
        version = table.getTableConfig().getTableVersion().versionCode()
        timeline_layout = table.getTimelineLayoutVersion().getVersion()
        if metastore_uri and timeline_layout > TRINO_MAX_TIMELINE_LAYOUT:
            raise ValueError(
                f"Hudi table at {output} uses timeline layout {timeline_layout}. "
                f"Trino 470 supports up to layout {TRINO_MAX_TIMELINE_LAYOUT}. "
                "Use a fresh output to register the table."
            )
    elif metastore_uri:
        version = TRINO_HUDI_TABLE_VERSION
    else:
        return {}

    return {"hoodie.write.table.version": str(version), "hoodie.write.auto.upgrade": "false"}


def hive_sync_options(
    metastore_uri: str | None,
    database: str,
    table: str,
    *,
    read_optimized: bool = False,
) -> dict[str, str]:
    """Register date partitions when a Hive Metastore is configured."""
    if not metastore_uri:
        return {}

    options = {
        "hoodie.datasource.hive_sync.enable": "true",
        "hoodie.datasource.hive_sync.mode": "hms",
        "hoodie.datasource.hive_sync.metastore.uris": metastore_uri,
        "hoodie.datasource.hive_sync.database": database,
        "hoodie.datasource.hive_sync.table": table,
        "hoodie.datasource.hive_sync.partition_fields": "date",
        "hoodie.datasource.hive_sync.support_timestamp": "true",
    }
    if read_optimized:
        options.update(
            {
                "hoodie.datasource.hive_sync.table.strategy": "RO",
                "hoodie.datasource.hive_sync.skip_ro_suffix": "true",
            }
        )
    return options
