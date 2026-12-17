import argparse
import json
import sys
from datetime import timedelta
from pathlib import Path

from fl_model.prove import dbt, prove
from fl_model.simulate import CUTOFF, DAYS, START, Scenario, simulate
from fl_model.warehouse import load, reset, target


def main() -> None:
    p = argparse.ArgumentParser(prog="fl-model")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("load", "build", "prove"):
        sp = sub.add_parser(name)
        sp.add_argument("--target", choices=("duckdb", "bigquery"), default="duckdb")
        sp.add_argument("--users", type=int, default=10000)
        sp.add_argument("--seed", type=int, default=7)
        sp.add_argument("--out", type=Path, default=Path("results"))
    a = p.parse_args()
    t = target(a.target)
    sc = Scenario(users=a.users, seed=a.seed)
    if a.cmd == "load":
        w = simulate(sc)
        reset(t)
        load(t, w.batches[1], START + timedelta(days=CUTOFF))
        load(t, w.batches[2], START + timedelta(days=DAYS))
        print(
            json.dumps(
                {"events": len(w.events), "agent_interactions": len(w.interactions), "users": len(w.users)}
            )
        )
    elif a.cmd == "build":
        result = dbt(t, "build")
        print(json.dumps(result))
        sys.exit(result["exit_code"])
    else:
        result = prove(t, sc)
        a.out.mkdir(parents=True, exist_ok=True)
        (a.out / f"model_proof_{a.target}_{a.users}.json").write_text(
            json.dumps(result, indent=2, default=str)
        )
        print(json.dumps({"passed": result["passed"], "checks": result["checks"]}))
        sys.exit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
