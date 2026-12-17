import json
import os
import signal
import subprocess
from pathlib import Path

import pyspark

from fl_stream.config import Settings
from fl_stream.spec import StreamSpec, rules_json


def packages() -> str:
    return (
        f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__},org.postgresql:postgresql:42.7.4"
    )


def job_command(s: Settings, spec: StreamSpec, topic: str, max_offsets: int) -> list[str]:
    s.work.mkdir(parents=True, exist_ok=True)
    rules = s.work / "rules.json"
    rules.write_text(rules_json(spec))
    return [
        s.spark_submit,
        "--master",
        "local[2]",
        "--packages",
        packages(),
        "--driver-java-options",
        "-Duser.timezone=UTC",
        "--class",
        "faultline.stream.StreamJob",
        str(s.job_jar),
        "--rules",
        str(rules),
        "--bootstrap",
        s.bootstrap,
        "--topic",
        topic,
        "--dlq-topic",
        f"{topic}-dlq",
        "--jdbc",
        s.jdbc_url,
        "--checkpoint",
        str(s.work / "checkpoints" / topic),
        "--progress",
        str(s.work / f"progress-{topic}.jsonl"),
        "--max-offsets",
        str(max_offsets),
    ]


def start_job(
    s: Settings, spec: StreamSpec, topic: str, max_offsets: int, log: Path
) -> subprocess.Popen[bytes]:
    out = log.open("ab")
    return subprocess.Popen(
        job_command(s, spec, topic, max_offsets), stdout=out, stderr=out, start_new_session=True
    )


def kill(p: subprocess.Popen[bytes], sig: int = signal.SIGKILL) -> int:
    if p.poll() is None:
        os.killpg(p.pid, sig)
    return p.wait()


def produce(s: Settings, topic: str, lines: list[str], name: str) -> dict:
    path = s.work / f"{name}.tsv"
    path.write_text("\n".join(lines) + "\n")
    p = subprocess.run(
        [
            "java",
            "-jar",
            str(s.producer_jar),
            "--bootstrap",
            s.bootstrap,
            "--topic",
            topic,
            "--input",
            str(path),
        ],
        capture_output=True,
        text=True,
    )
    stats = [line for line in p.stdout.splitlines() if line.startswith("{")]
    return (
        json.loads(stats[-1]) if p.returncode == 0 and stats else {"failed": True, "stderr": p.stderr[-2000:]}
    )


def progress(s: Settings, topic: str) -> list[dict]:
    path = s.work / f"progress-{topic}.jsonl"
    return [json.loads(x) for x in path.read_text().splitlines() if x] if path.exists() else []
