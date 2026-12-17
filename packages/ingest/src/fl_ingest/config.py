import os
from dataclasses import dataclass

AZURITE = (
    "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
)


@dataclass(frozen=True)
class Settings:
    warehouse_dsn: str
    source_dsn: str
    mongo_uri: str
    mongo_db: str
    blob_conn: str
    blob_container: str


def settings() -> Settings:
    env = os.environ.get
    return Settings(
        warehouse_dsn=env("FL_WAREHOUSE_DSN", "postgresql://fl@localhost:5432/warehouse"),
        source_dsn=env("FL_SOURCE_DSN", "postgresql://fl@localhost:5432/appdb"),
        mongo_uri=env("FL_MONGO_URI", "mongodb://localhost:27017"),
        mongo_db=env("FL_MONGO_DB", "appdb"),
        blob_conn=env("FL_BLOB_CONN", AZURITE),
        blob_container=env("FL_BLOB_CONTAINER", "landing"),
    )
