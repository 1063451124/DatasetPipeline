"""Only the worker owns the execution lock and the business client."""

import argparse
import sys
from pathlib import Path

from .dispatch import receive, run_lock
from .metadata_store import MetadataStore
from .models import Connection, Control
from .pipeline import Pipeline
from .run_control import RunControl
from .targets.mongo import MongoAdapter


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
        adapter = MongoAdapter(store.known_target)
        Pipeline(control, root, adapter, Connection.direct(data["target"])).execute(args.request_id)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit(1)
