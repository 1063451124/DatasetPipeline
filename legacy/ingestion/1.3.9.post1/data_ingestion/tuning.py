"""Choose the next package from comparable completed package measurements."""

from statistics import median

WINDOW = 2
MIN_ROWS = 512


def initial_limits(caps):
    limits = {
        "package_rows": min(caps["package_rows"], max(8192, caps["package_rows"] // 2)),
        "batch_rows": min(caps["batch_rows"], max(128, caps["batch_rows"] // 2)),
        "convert_workers": min(caps["convert_workers"], 4),
    }
    if "parquet_batch_rows" in caps:
        size = caps["parquet_batch_rows"]
        limits["parquet_batch_rows"] = min(size, max(128, size // 2))
    return limits


def _record(state, sample, decision):
    state["decision"] = decision
    history = state.setdefault("history", [])
    history.append({"unit": sample["unit"], "first_ordinal": sample.get("first_ordinal"), **decision})
    del history[:-16]


def _comparable(left, right):
    if left["unit"] != right["unit"]:
        return False
    if abs(left["accepted_share"] - right["accepted_share"]) > 0.10:
        return False
    low, high = sorted((left["bytes_per_row"], right["bytes_per_row"]))
    return high <= 1.25 * low


def _candidate(limits, caps, signal, tried, source_format):
    package = limits["package_rows"]
    batch = limits["batch_rows"]
    workers = limits["convert_workers"]
    grow_batch = min(caps["batch_rows"], batch * 2)
    small_batch = max(min(caps["batch_rows"], 128), batch // 2)
    grow_package = min(caps["package_rows"], package * 2)
    candidates = {
        "read": [("convert_workers", max(1, workers // 2))],
        "convert_wait": [("convert_workers", min(caps["convert_workers"], workers * 2))],
        "sink_write": [("batch_rows", grow_batch), ("batch_rows", small_batch)],
        "local_receipts": [("batch_rows", grow_batch), ("package_rows", grow_package)],
        "staging": [("package_rows", grow_package), ("batch_rows", grow_batch)],
        "mixed": [],
    }
    if signal == "read" and source_format == "parquet":
        parquet_rows = limits["parquet_batch_rows"]
        candidates["read"].insert(0, ("parquet_batch_rows", min(caps["parquet_batch_rows"], parquet_rows * 2)))
    return next(((name, value) for name, value in candidates[signal]
                 if value != limits[name] and [name, value] not in tried), None)


def observe(state, caps, sample, *, comparable=True):
    """Try one knob after two samples. Keep it only if measured throughput holds."""
    if sample["rows"] < MIN_ROWS or sample["seconds"] <= 0 or not comparable:
        return
    stages = {name: sample[name] for name in ("read", "convert_wait", "sink_write", "local_receipts")}
    stages["staging"] = round(max(0.0, sample["seconds"] - sum(stages.values())), 6)
    signal = max(stages, key=stages.get)
    sample = {
        **sample, "staging": stages["staging"],
        "bottleneck": signal if stages[signal] >= 0.48 * sample["seconds"] else "mixed",
        "rows_per_second": round(sample["rows"] / sample["seconds"], 2),
    }
    state["last_sample"] = sample
    signal = sample["bottleneck"]
    limits = state["limits"]
    window = state.setdefault("window", [])
    trial = state.get("trial")
    if trial and not _comparable(trial["reference"], sample):
        state["limits"] = trial["from"]
        state.pop("trial")
        window.clear()
        state["context"] = sample
        state["tried"] = []
        _record(state, sample, {"action": "cancel", "knob": trial["knob"], "from": trial["to"][trial["knob"]],
                                "to": trial["from"][trial["knob"]], "reason": "workload_changed"})
        return
    if not trial:
        context = state.get("context")
        if context and (signal != context["bottleneck"] or not _comparable(context, sample)):
            window.clear()
            state["tried"] = []
        state["context"] = sample
    window.append(sample)
    if len(window) < WINDOW:
        return

    throughput = median(item["rows_per_second"] for item in window)
    window.clear()
    if trial:
        baseline = trial["throughput"]
        # Reclaim conversion capacity during a read bottleneck if throughput stays close.
        reclaim = trial["knob"] == "convert_workers" and trial["reason"] == "read"
        tolerance = 0.97 if reclaim else 1.05
        retained = throughput >= baseline * tolerance
        if not retained:
            state["limits"] = trial["from"]
        _record(state, sample, {
            "action": "keep" if retained else "revert", "knob": trial["knob"],
            "from": trial["from"][trial["knob"]], "to": trial["to"][trial["knob"]],
            "reason": trial["reason"], "baseline_rows_per_second": baseline, "trial_rows_per_second": throughput,
        })
        state["evaluated"] = state.get("evaluated", 0) + 1
        state.setdefault("tried", []).append([trial["knob"], trial["to"][trial["knob"]]])
        state.pop("trial")
        return
    change = _candidate(limits, caps, signal, state.get("tried", []), sample.get("source_format"))
    if change:
        name, value = change
        proposed = {**limits, name: value}
        state["trial"] = {"from": limits, "to": proposed, "knob": name, "throughput": throughput,
                          "reference": sample, "reason": signal}
        state["limits"] = proposed
        _record(state, sample, {"action": "probe", "knob": name, "from": limits[name], "to": value, "reason": signal})
