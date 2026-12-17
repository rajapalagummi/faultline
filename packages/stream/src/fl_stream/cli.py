import argparse
import json
import subprocess
import sys
from pathlib import Path

from fl_stream import db
from fl_stream.config import settings
from fl_stream.prove import create_topics, prove
from fl_stream.runner import job_command
from fl_stream.spec import load_spec, rules_json


def main() -> None:
    p = argparse.ArgumentParser(prog="fl-stream")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("init", "rules", "run", "prove", "status"):
        sp = sub.add_parser(name)
        sp.add_argument("--contract", type=Path, default=Path("contracts/stream/product_events.yaml"))
        sp.add_argument("--rows", type=int, default=50000)
        sp.add_argument("--fault-rate", type=float, default=0.02)
        sp.add_argument("--seed", type=int, default=7)
        sp.add_argument("--partitions", type=int, default=6)
        sp.add_argument("--max-offsets", type=int, default=20000)
        sp.add_argument("--restart-broker")
        sp.add_argument("--out", type=Path, default=Path("results"))
    a = p.parse_args()
    s = settings()
    spec = load_spec(a.contract)
    if a.cmd == "init":
        db.init(s.warehouse_dsn, spec)
        create_topics(s, spec.topic, a.partitions)
        print(json.dumps({"initialized": spec.contract.name, "topic": spec.topic}))
    elif a.cmd == "rules":
        print(rules_json(spec))
    elif a.cmd == "run":
        sys.exit(subprocess.run(job_command(s, spec, spec.topic, a.max_offsets)).returncode)
    elif a.cmd == "status":
        print(json.dumps(db.counts(s.warehouse_dsn, spec)))
    else:
        result = prove(s, spec, a.rows, a.fault_rate, a.seed, a.restart_broker)
        a.out.mkdir(parents=True, exist_ok=True)
        (a.out / f"stream_proof_{a.rows}.json").write_text(json.dumps(result, indent=2, default=str))
        print(json.dumps({"passed": result["passed"], "checks": result["checks"]}))
        sys.exit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
