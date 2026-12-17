import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    bootstrap: str
    warehouse_dsn: str
    jdbc_url: str
    spark_submit: str
    job_jar: Path
    producer_jar: Path
    work: Path


def settings() -> Settings:
    env = os.environ.get
    return Settings(
        bootstrap=env("FL_KAFKA_BOOTSTRAP", "localhost:9092"),
        warehouse_dsn=env("FL_WAREHOUSE_DSN", "postgresql://fl@localhost:5432/warehouse"),
        jdbc_url=env("FL_JDBC_URL", "jdbc:postgresql://localhost:5432/warehouse?user=fl"),
        spark_submit=env("FL_SPARK_SUBMIT", "spark-submit"),
        job_jar=Path(env("FL_STREAM_JOB_JAR", "jvm/stream-job/target/fl-stream-job-0.1.0.jar")),
        producer_jar=Path(env("FL_PRODUCER_JAR", "jvm/producer/target/fl-producer-0.1.0.jar")),
        work=Path(env("FL_STREAM_WORK", ".fl-stream")),
    )
