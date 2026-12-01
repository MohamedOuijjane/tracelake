"""Register the TraceLake connections in the Airflow metadata database."""

import json
import os

from airflow.models.connection import Connection
from airflow.utils.session import create_session


def register_connections() -> None:
    connections = {
        "tracelake_spark": {
            "conn_type": "spark",
            "host": "spark://spark-master",
            "port": 7077,
        },
        "tracelake_trino": {
            "conn_type": "trino",
            "host": "trino",
            "port": 8080,
            "login": "airflow",
            "schema": "default",
            "extra": json.dumps({"catalog": "hudi", "protocol": "http"}),
        },
        "tracelake_minio": {
            "conn_type": "aws",
            "login": os.environ["MINIO_ROOT_USER"],
            "password": os.environ["MINIO_ROOT_PASSWORD"],
            "extra": json.dumps({"endpoint_url": "http://minio:9000", "region_name": "us-east-1"}),
        },
    }

    with create_session() as session:
        for conn_id, options in connections.items():
            connection = session.query(Connection).filter_by(conn_id=conn_id).one_or_none()
            if connection is None:
                connection = Connection(conn_id=conn_id)
                session.add(connection)
            for field, value in options.items():
                setattr(connection, field, value)


if __name__ == "__main__":
    register_connections()
