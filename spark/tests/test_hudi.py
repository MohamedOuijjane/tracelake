from common.hudi import hive_sync_options, trino_table_options


def test_local_writes_keep_hive_sync_disabled(spark, tmp_path):
    assert hive_sync_options(None, "silver", "spans") == {}
    assert trino_table_options(spark, tmp_path.as_uri(), None) == {}


def test_trino_facing_silver_uses_legacy_timeline_and_canonical_table_name(spark, tmp_path):
    uri = "thrift://lakehouse-metastore:9083"
    assert trino_table_options(spark, tmp_path.as_uri(), uri) == {
        "hoodie.write.table.version": "6",
        "hoodie.write.auto.upgrade": "false",
    }
    silver = hive_sync_options(uri, "silver", "spans", read_optimized=True)
    assert silver["hoodie.datasource.hive_sync.table"] == "spans"
    assert silver["hoodie.datasource.hive_sync.table.strategy"] == "RO"
    assert silver["hoodie.datasource.hive_sync.skip_ro_suffix"] == "true"


def test_gold_registers_its_copy_on_write_table():
    uri = "thrift://lakehouse-metastore:9083"
    gold = hive_sync_options(uri, "gold", "red_metrics")
    assert gold["hoodie.datasource.hive_sync.metastore.uris"] == uri
    assert gold["hoodie.datasource.hive_sync.database"] == "gold"
    assert gold["hoodie.datasource.hive_sync.table"] == "red_metrics"
    assert gold["hoodie.datasource.hive_sync.partition_fields"] == "date"
    assert "hoodie.datasource.hive_sync.table.strategy" not in gold


def test_service_calls_registers_the_canonical_read_optimized_table():
    options = hive_sync_options(
        "thrift://lakehouse-metastore:9083", "silver", "service_calls", read_optimized=True
    )
    assert options["hoodie.datasource.hive_sync.table"] == "service_calls"
    assert options["hoodie.datasource.hive_sync.database"] == "silver"
    assert options["hoodie.datasource.hive_sync.table.strategy"] == "RO"
    assert options["hoodie.datasource.hive_sync.skip_ro_suffix"] == "true"


def _existing_table(spark, version, layout):
    from unittest.mock import MagicMock

    mock = MagicMock()
    jvm = mock.sparkContext._jvm
    jvm.org.apache.hadoop.fs.Path.return_value.getFileSystem.return_value.exists.return_value = True
    table = jvm.org.apache.hudi.common.table.HoodieTableMetaClient.builder.return_value
    table = table.setConf.return_value.setBasePath.return_value.build.return_value
    table.getTableConfig.return_value.getTableVersion.return_value.versionCode.return_value = (
        version
    )
    table.getTimelineLayoutVersion.return_value.getVersion.return_value = layout
    return mock


def test_existing_layout_is_preserved(spark):
    mock = _existing_table(spark, 6, 1)
    assert trino_table_options(
        mock, "s3a://silver/existing", "thrift://lakehouse-metastore:9083"
    ) == {
        "hoodie.write.table.version": "6",
        "hoodie.write.auto.upgrade": "false",
    }


def test_incompatible_existing_layout_is_rejected_before_writing(spark):
    import pytest

    mock = _existing_table(spark, 8, 2)
    with pytest.raises(ValueError, match="timeline layout 2"):
        trino_table_options(mock, "s3a://silver/existing", "thrift://lakehouse-metastore:9083")


def test_unsynced_existing_table_is_not_downgraded(spark):
    mock = _existing_table(spark, 8, 2)
    assert (
        trino_table_options(mock, "s3a://silver/existing", None)["hoodie.write.table.version"]
        == "8"
    )


def test_canonical_hive3_endpoint_is_supported():
    options = hive_sync_options("thrift://hive-metastore:9083", "silver", "spans")
    assert options["hoodie.datasource.hive_sync.metastore.uris"] == "thrift://hive-metastore:9083"


def test_unrecognized_sync_endpoints_fail_closed():
    import pytest

    with pytest.raises(ValueError, match="not supported"):
        hive_sync_options("thrift://unknown:9083", "gold", "red_metrics")


def test_nonempty_unregistered_output_is_rejected_before_creation():
    from unittest.mock import MagicMock

    import pytest

    spark = MagicMock()
    path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path.return_value
    filesystem = path.getFileSystem.return_value
    filesystem.exists.side_effect = [False, True]
    filesystem.listStatus.return_value = [MagicMock()]
    with pytest.raises(ValueError, match="nonempty without Hudi metadata"):
        trino_table_options(spark, "s3a://silver/spans", "thrift://hive-metastore:9083")
    spark.sparkContext._jvm.org.apache.hudi.common.table.HoodieTableMetaClient.builder.assert_not_called()
