# Hive Metastore ? TraceLake

The official root Compose deployment uses the secure `Dockerfile.hive3`,
Hive Metastore 3.1.3, a fresh PostgreSQL metadata volume and canonical Trino.
Follow the [canonical startup and recovery guide](../../docs/lakehouse-canonical.md).

Hive 4.0.1 rejects Hudi 1.0.2's legacy Thrift method with
`Invalid method name: get_table`. The old Dockerfile and metadata volume are
retained for historical reference; neither is selected by `make up-full`.
Never connect Hive 3 to the Hive 4 database.
