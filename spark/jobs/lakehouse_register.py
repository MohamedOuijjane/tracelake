"""Register existing canonical Hudi tables in Hive; never run a Hudi writer.

Default: read-only preflight. --apply --writers-stopped permits Hive metadata sync
only, during an operator-controlled window with all writers/maintenance stopped.
"""

import argparse
import hashlib
import json
from dataclasses import dataclass
from datetime import date

from common.spark_session import get_spark

METASTORE = "thrift://hive-metastore:9083"
INPUT_FORMAT = "org.apache.hudi.hadoop.HoodieParquetInputFormat"


@dataclass(frozen=True)
class Table:
    database: str
    name: str
    kind: str
    keys: str

    @property
    def path(self):
        return f"s3a://{self.database}/{self.name}"


TABLES = (
    Table("silver", "spans", "MERGE_ON_READ", "trace_id,span_id"),
    Table("silver", "service_calls", "MERGE_ON_READ", "trace_id,span_id"),
    Table("gold", "red_metrics", "COPY_ON_WRITE", "service,minute"),
)


def validate_properties(table, properties):
    expected = {
        "hoodie.table.name": table.name,
        "hoodie.table.type": table.kind,
        "hoodie.table.version": "6",
        "hoodie.timeline.layout.version": "1",
        "hoodie.table.recordkey.fields": table.keys,
        "hoodie.table.partition.fields": "date",
    }
    for key, value in expected.items():
        if properties.get(key) != value:
            raise ValueError(f"{table.path}: expected {key}={value}; refusing registration")


def partition_locations(table, paths):
    locations = {}
    for path in paths:
        if not path.startswith("date=") or "/" in path:
            raise ValueError(f"Unexpected partition at {table.path}: {path}")
        value = path.removeprefix("date=")
        if date.fromisoformat(value).isoformat() != value:
            raise ValueError("Noncanonical date partition")
        locations[(value,)] = table.path + "/" + path
    if not locations:
        raise ValueError(f"No stored partitions found at {table.path}")
    return locations


def validate_catalog(table, existing, schema, partitions, *, complete=False):
    if existing is None:
        if complete:
            raise ValueError(f"Hive table missing after sync: {table.database}.{table.name}")
        return
    if (
        existing["location"].rstrip("/") != table.path
        or existing["type"] != "EXTERNAL_TABLE"
        or existing["input_format"] != INPUT_FORMAT
        or existing["partition_keys"] != [("date", "string")]
        or existing["schema"] != schema
    ):
        raise ValueError(f"Conflicting Hive definition for {table.database}.{table.name}")
    for values, location in existing["partitions"].items():
        if partitions.get(values) != location.rstrip("/"):
            raise ValueError(f"Conflicting Hive partition for {table.database}.{table.name}")
    if complete and existing["partitions"] != partitions:
        raise ValueError(f"Incomplete Hive partitions for {table.database}.{table.name}")


def manifest(spark, table):
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    root = jvm.org.apache.hadoop.fs.Path(table.path)
    fs = root.getFileSystem(conf)
    properties_path = jvm.org.apache.hadoop.fs.Path(root, ".hoodie/hoodie.properties")
    with_stream = fs.open(properties_path)  # Missing metadata is an error, never initialize it.
    try:
        raw = bytes(with_stream.readAllBytes())
    finally:
        with_stream.close()
    properties = jvm.java.util.Properties()
    properties.load(jvm.java.io.ByteArrayInputStream(raw))
    values = {
        str(key): str(properties.getProperty(key)) for key in properties.stringPropertyNames()
    }
    validate_properties(table, values)
    files = []
    iterator = fs.listFiles(root, True)
    while iterator.hasNext():
        status = iterator.next()
        name = str(status.getPath())
        files.append((name, status.getLen(), status.getModificationTime()))
    return hashlib.sha256(raw).hexdigest(), tuple(sorted(files))


def sync_properties(jvm, table):
    props = jvm.java.util.Properties()
    common = jvm.org.apache.hudi.sync.common.HoodieSyncConfig
    hive = jvm.org.apache.hudi.hive.HiveSyncConfig
    settings = [
        (common.META_SYNC_BASE_PATH, table.path),
        (common.META_SYNC_DATABASE_NAME, table.database),
        (common.META_SYNC_TABLE_NAME, table.name),
        (common.META_SYNC_PARTITION_FIELDS, "date"),
        (
            common.META_SYNC_PARTITION_EXTRACTOR_CLASS,
            "org.apache.hudi.hive.MultiPartKeysValueExtractor",
        ),
        (common.META_SYNC_USE_FILE_LISTING_FROM_METADATA, "false"),
        (common.META_SYNC_INCREMENTAL, "false"),
        (hive.METASTORE_URIS, METASTORE),
        (hive.HIVE_SYNC_MODE, "hms"),
        (hive.HIVE_AUTO_CREATE_DATABASE, "true"),
        (hive.HIVE_IGNORE_EXCEPTIONS, "false"),
        (hive.HIVE_CREATE_MANAGED_TABLE, "false"),
        (hive.RECREATE_HIVE_TABLE_ON_ERROR, "false"),
        (hive.HIVE_SUPPORT_TIMESTAMP_TYPE, "true"),
        (hive.HIVE_SYNC_AS_DATA_SOURCE_TABLE, "false"),
        (hive.HIVE_SYNC_TABLE_STRATEGY, "RO"),
        (hive.HIVE_SKIP_RO_SUFFIX_FOR_READ_OPTIMIZED_TABLE, "true"),
    ]
    for key, value in settings:
        props.setProperty(key.key(), value)
    return props


def catalog(hms, table, partition_client):
    if table.database not in list(hms.getAllDatabases()) or not hms.tableExists(
        table.database, table.name
    ):
        return None
    stored = hms.getTable(table.database, table.name)
    sd = stored.getSd()
    fields = list(sd.getCols()) + list(stored.getPartitionKeys())
    parts = partition_client.getAllPartitions(table.name)
    return {
        "location": str(sd.getLocation()),
        "type": str(stored.getTableType()),
        "input_format": str(sd.getInputFormat()),
        "schema": {str(f.getName()): str(f.getType()).lower().replace(" ", "") for f in fields},
        "partition_keys": [(str(f.getName()), str(f.getType())) for f in stored.getPartitionKeys()],
        "partitions": {
            tuple(str(v) for v in p.getValues()): str(p.getStorageLocation()) for p in parts
        },
    }


def validate_idle(meta, table):
    # Layout 1 can retain older requested/inflight files beside completed files.
    # Hudi's logical timeline resolves those states; raw filename tests are unsafe.
    instants = meta.getActiveTimeline().getInstantsAsStream().iterator()
    while instants.hasNext():
        instant = instants.next()
        if not instant.isCompleted():
            raise ValueError(f"Pending active Hudi instant at {table.path}: {instant}")


def inspect_table(spark, hms, table):
    before = manifest(spark, table)
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    props = sync_properties(jvm, table)
    storage_conf = jvm.org.apache.hudi.storage.hadoop.HadoopStorageConfiguration(conf)
    meta = (
        jvm.org.apache.hudi.common.table.HoodieTableMetaClient.builder()
        .setConf(storage_conf)
        .setBasePath(table.path)
        .build()
    )
    validate_idle(meta, table)
    config = jvm.org.apache.hudi.hive.HiveSyncConfig(props, conf)
    client = jvm.org.apache.hudi.hive.HoodieHiveSyncClient(config, meta)
    try:
        parquet = client.getStorageSchema(True)
        converted = jvm.org.apache.hudi.hive.util.HiveSchemaUtil.convertParquetSchemaToHiveSchema(
            parquet, True
        )
        schema = {str(k).strip("`"): str(v).lower().replace(" ", "") for k, v in converted.items()}
        partitions = partition_locations(
            table, [str(p) for p in client.getAllPartitionPathsOnStorage()]
        )
        existing = catalog(hms, table, client)
    finally:
        client.close()
    validate_catalog(table, existing, schema, partitions)
    print(
        "REGISTRATION_PLAN",
        json.dumps(
            {
                "table": f"{table.database}.{table.name}",
                "path": table.path,
                "schema": schema,
                "partitions": list(partitions.values()),
                "objects": len(before[1]),
                "manifest": hashlib.sha256(repr(before).encode()).hexdigest(),
            }
        ),
        flush=True,
    )
    return table, before, props, meta, schema, partitions


def register(spark, *, apply=False):
    jvm = spark.sparkContext._jvm
    source = str(
        jvm.java.lang.Class.forName("org.apache.hudi.hive.HiveSyncTool")
        .getProtectionDomain()
        .getCodeSource()
        .getLocation()
        .getPath()
    )
    if not source.endswith("hudi-spark3.5-bundle_2.12-1.0.2.jar"):
        raise ValueError("Registration requires the repository-pinned Hudi 1.0.2 bundle")
    # HiveSyncTool copies its URI property into Hadoop conf internally. Direct
    # read-only HiveSyncClient preflight must do the same, never fall back to Derby.
    spark.sparkContext._jsc.hadoopConfiguration().set("hive.metastore.uris", METASTORE)
    hive_conf = jvm.org.apache.hadoop.hive.conf.HiveConf()
    hive_conf.set("hive.metastore.uris", METASTORE)
    hms = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(hive_conf)
    try:
        plans = [inspect_table(spark, hms, table) for table in TABLES]
        # Preflight every table before changing any Hive metadata.
        for table, before, props, meta, schema, partitions in plans:
            if manifest(spark, table) != before:
                raise RuntimeError("Hudi files changed during preflight; stop writers/maintenance")
            if apply:
                option = jvm.org.apache.hudi.common.util.Option.of(meta)
                config = jvm.org.apache.hudi.hive.HiveSyncConfig(
                    props, spark.sparkContext._jsc.hadoopConfiguration()
                )
                check = jvm.org.apache.hudi.hive.HoodieHiveSyncClient(config, meta)
                try:
                    validate_catalog(table, catalog(hms, table, check), schema, partitions)
                    tool = jvm.org.apache.hudi.hive.HiveSyncTool(
                        props, spark.sparkContext._jsc.hadoopConfiguration(), option
                    )
                    # The pinned method closes its client in finally.
                    tool.syncHoodieTable()
                    validate_catalog(
                        table, catalog(hms, table, check), schema, partitions, complete=True
                    )
                finally:
                    check.close()
        for table, before, *_ in plans:
            if manifest(spark, table) != before:
                raise RuntimeError(f"Hudi objects changed during registration: {table.path}")
            print(
                "HUDI_UNCHANGED",
                table.path,
                hashlib.sha256(repr(before).encode()).hexdigest(),
                flush=True,
            )
        print(
            "METADATA_REGISTRATION_PASSED" if apply else "REGISTRATION_PREFLIGHT_PASSED", flush=True
        )
    finally:
        hms.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="Update Hive metadata only")
    parser.add_argument(
        "--writers-stopped", action="store_true", help="Confirm exclusive operator window"
    )
    args = parser.parse_args()
    if args.apply and not args.writers_stopped:
        parser.error("--apply requires --writers-stopped; stop all writers and maintenance first")
    spark = get_spark("lakehouse-metadata-registration", include_packages=False)
    spark.sparkContext.setLogLevel("WARN")
    try:
        register(spark, apply=args.apply)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
