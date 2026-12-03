# Hive Metastore — TraceLake

## Overview

TraceLake uses Apache Hive Metastore backed by PostgreSQL to manage metadata for Hudi tables stored in MinIO.

- **PostgreSQL:** persists Metastore metadata.
- **Hive Metastore:** exposes metadata through Thrift on port `9083`.
- **Trino:** accesses the Hive Metastore using the Hudi catalog.
- **MinIO:** stores the actual lakehouse data files.

## Configuration

The following environment variables must be set in `.env`:

```dotenv
HIVE_DB_NAME=metastore_db
HIVE_DB_USER=hive
HIVE_DB_PASSWORD=<local-password>
```

The Hive Metastore Docker image is built from `lakehouse/hive-metastore/Dockerfile`, which adds the PostgreSQL JDBC driver to Apache Hive 4.0.1.

## Start the services

From the project root:

```powershell
docker compose --profile full up -d --build hive-metastore
docker compose --profile full up -d trino
```

## Verify the services

Check Hive Metastore health:

```powershell
docker compose --profile full ps hive-metastore
```

Expected status: `healthy`.

Query the Hudi catalog through Trino:

```powershell
docker compose --profile full exec trino trino --execute "SHOW SCHEMAS FROM hudi"
```

A fresh Metastore should return at least `default` and `information_schema`.

## Hive Sync compatibility

Hive 4.0.1 removed the `get_table` Thrift method used by the Hive client
bundled with the current Spark/Hudi writer. The Hudi commit to MinIO can
succeed before Hive Sync raises `Invalid method name: 'get_table'`. A Trino
schema listing can still succeed because Trino uses a different client.
See the [upstream Hudi issue](https://github.com/apache/hudi/issues/18671).

## Query populated Hudi tables

With a compatible metastore, follow the [Hudi registration guide](../hudi/README.md#register-and-query-silver-and-gold)
to write Silver and Gold data, synchronize table metadata, and verify the
registered tables with Trino SQL.

## Compatible Hive Sync deployment

Use the optional [Hive 3.1.3 setup](../../docs/lakehouse.md) with its own PostgreSQL volume and Trino catalog. The main Hive 4 stack remains unchanged. See [actual compatibility evidence](../../docs/hive-sync-compatibility-test.md).
