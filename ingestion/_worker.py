"""Only the worker owns the execution lock and the business client."""

import argparse
import sys
from pathlib import Path

from .dispatch import receive, run_lock
from .metadata_store import MetadataStore
from .models import Connection, Control, Target
from .pipeline import Pipeline
from .run_control import RunControl
from .targets.router import adapter_for


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--request-id", required=True)
    args = parser.parse_args()
    data = receive(sys.stdin.buffer, args.run_id, args.request_id)
    root = Path(data["root"])
    with run_lock(root, args.run_id):
        store = MetadataStore(Control(**data["control"]))
        control = RunControl(store, args.run_id)
        plan = store.get_plan(control.plan_id)
        adapter = adapter_for(Target.from_identity(plan.payload["target_identity"]), store.known_target)
        Pipeline(control, root, adapter, Connection.direct(data["target"])).execute(args.request_id)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit(1)
