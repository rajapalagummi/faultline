import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from faultline_core.contract import load_dir

CONTRACTS = Path(os.environ.get("FL_CONTRACTS", "/opt/faultline/contracts/product"))

with DAG(
    dag_id=f"fl_ingest_{CONTRACTS.name}",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2), "execution_timeout": timedelta(minutes=30)},
    tags=["faultline", "ingest"],
):
    init = BashOperator(task_id="init", bash_command=f"fl-ingest init --contracts {CONTRACTS}")
    tasks: dict[str, BashOperator] = {}
    for c in load_dir(CONTRACTS):
        task = BashOperator(
            task_id=f"ingest_{c.name}",
            bash_command=f"fl-ingest run --contracts {CONTRACTS} --dataset {c.name}",
        )
        init >> task
        for f in c.fields:
            if f.ref and f.ref_table in tasks:
                tasks[f.ref_table] >> task
        tasks[c.name] = task
