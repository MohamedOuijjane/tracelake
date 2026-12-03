#!/usr/bin/env bash
set -euo pipefail
umask 077
# Do not trace commands: database and object-store credentials are private.
export HIVE_CONF_DIR=/tmp/tracelake-hive-conf
mkdir -p "$HIVE_CONF_DIR"
xml_property() {
    printf '<property><name>%s</name><value>' "$1"
    printf '%s' "$2" | sed -e 's/&/\&amp;/g' -e 's/</\&lt;/g' -e 's/>/\&gt;/g'
    printf '</value></property>\n'
}
{
    printf '<configuration>\n'
    xml_property javax.jdo.option.ConnectionDriverName org.postgresql.Driver
    xml_property javax.jdo.option.ConnectionURL "jdbc:postgresql://${HIVE_DB_HOST:-metastore-db}:5432/${HIVE_DB_NAME:?Set HIVE_DB_NAME}"
    xml_property javax.jdo.option.ConnectionUserName "${HIVE_DB_USER:?Set HIVE_DB_USER}"
    xml_property javax.jdo.option.ConnectionPassword "${HIVE_DB_PASSWORD:?Set HIVE_DB_PASSWORD}"
    xml_property hive.metastore.warehouse.dir file:///tmp/hive-warehouse
    xml_property hive.metastore.schema.verification true
    xml_property fs.s3a.endpoint "${S3_ENDPOINT:-http://minio:9000}"
    xml_property fs.s3a.access.key "${MINIO_ROOT_USER:?Set MINIO_ROOT_USER}"
    xml_property fs.s3a.secret.key "${MINIO_ROOT_PASSWORD:?Set MINIO_ROOT_PASSWORD}"
    xml_property fs.s3a.path.style.access true
    xml_property fs.s3a.connection.ssl.enabled false
    printf '</configuration>\n'
} > "$HIVE_CONF_DIR/hive-site.xml"
export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:-} -Xmx768m"
if [[ "${INITIALIZE_SCHEMA:-false}" == "true" ]]; then
    # Explicit opt-in, only for a fresh dedicated Hive 3 database.
    "$HIVE_HOME/bin/schematool" -dbType postgres -initSchema
fi
"$HIVE_HOME/bin/schematool" -dbType postgres -info
"$HIVE_HOME/bin/schematool" -dbType postgres -validate
if [[ "${1:-serve}" == "initialize" ]]; then exit 0; fi
exec "$HIVE_HOME/bin/hive" --skiphadoopversion --skiphbasecp --service metastore
