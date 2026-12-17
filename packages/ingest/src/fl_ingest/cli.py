import argparse
import json
import sys
from pathlib import Path

from faultline_core.contract import load_dir

from fl_ingest.config import settings
from fl_ingest.prove import prove
from fl_ingest.seed import seed
from fl_ingest.sources import DriftError
from fl_ingest.warehouse import LoadFailed, init, run_dataset, status


def main() -> None:
    p = argparse.ArgumentParser(prog="fl-ingest")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("init", "run", "seed", "prove", "status"):
        sp = sub.add_parser(name)
        sp.add_argument("--contracts", type=Path, default=Path("contracts/product"))
        sp.add_argument("--dataset")
        sp.add_argument("--batch-size", type=int, default=50000)
        sp.add_argument("--rows", type=int, default=100000)
        sp.add_argument("--fault-rate", type=float, default=0.02)
        sp.add_argument("--seed", type=int, default=7)
        sp.add_argument("--out", type=Path, default=Path("results"))
    a = p.parse_args()
    s = settings()
    contracts = [c for c in load_dir(a.contracts) if a.dataset in (None, c.name)]
    if a.cmd == "init":
        init(s, contracts)
        print(json.dumps({"initialized": [c.name for c in contracts]}))
    elif a.cmd == "seed":
        truth = seed(s, contracts, a.rows, a.fault_rate, a.seed)
        print(json.dumps({c: sum(q.values()) for c, q in truth.quarantine.items()}))
    elif a.cmd == "status":
        for row in status(s):
            print(" | ".join(str(v) for v in row))
    elif a.cmd == "prove":
        result = prove(s, contracts, a.contracts, a.rows, a.fault_rate, a.seed)
        a.out.mkdir(parents=True, exist_ok=True)
        (a.out / f"proof_{a.rows}.json").write_text(json.dumps(result, indent=2, default=str))
        print(json.dumps({"passed": result["passed"], "checks": result["checks"]}))
        sys.exit(0 if result["passed"] else 1)
    else:
        summaries = []
        try:
            for c in contracts:
                summaries.append(run_dataset(s, c, a.batch_size))
        except DriftError as e:
            print(json.dumps({"datasets": summaries, "halted": str(e)}))
            sys.exit(2)
        except LoadFailed as e:
            print(json.dumps({"datasets": summaries, "failed": str(e)}))
            sys.exit(3)
        print(json.dumps({"datasets": summaries}))


if __name__ == "__main__":
    main()
