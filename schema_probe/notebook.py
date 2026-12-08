"""Notebook entry point for background scanning."""
from pathlib import Path

from .task import read_log, start_task, task_running


def start_scan(selection: list[str], output_root: str | Path, *, dataset_name: str,
               catalog: str, force_rescan: bool = False, mode: str = "full",
               sample_percent: float = 1.0):
    args = ["scan", *selection, "--output", str(output_root), "--dataset-name", dataset_name,
            "--catalog", catalog, "--mode", mode, "--sample-percent", str(sample_percent)]
    if force_rescan:
        args.append("--force-rescan")
    return start_task(args, Path(output_root) / "probe.log")


def poll_scan(task, offset: int = 0):
    log, next_offset = read_log(task, offset)
    return {"running": task_running(task), "log": log, "offset": next_offset}


def inspect_selection(selection: list[str], *, catalog: str, mode: str = "full",
                      sample_percent: float = 1.0, evidence_max_chars: int = 512,
                      id_inputs: list[list[str]] | None = None):
    import duckdb
    from dataclasses import asdict
    from dataset_catalog import open_catalog
    from .runner import ENGINE_VERSION, _fingerprint, _identity, _LockedCatalog
    from .source import content_fingerprint, prepare_files, resolve_files

    store = open_catalog(catalog)
    if not catalog.startswith(("postgres://", "postgresql://")):
        store = _LockedCatalog(store, catalog)
    store.ensure_schema()
    inputs = prepare_files(resolve_files(selection), sniff_rows=20480, threads=1)
    inputs, _ = _identity(inputs, store, None)
    fingerprint = _fingerprint({
        "mode": mode, "sample_percent": sample_percent if mode == "sample" else None,
        "evidence_max_chars": evidence_max_chars, "id_inputs": id_inputs or [],
        "engine_version": ENGINE_VERSION, "duckdb_version": duckdb.__version__,
        "parsers": [asdict(parser) for parser in inputs.parsers],
    })
    return store.find_latest_observation(content_fingerprint(inputs.snapshots), fingerprint)


async def _monitor(task, status):
    import asyncio
    import html
    import json
    from urllib.parse import quote
    from IPython.display import HTML, display

    offset = 0
    buffer = ""
    while True:
        state = poll_scan(task, offset)
        offset = state["offset"]
        buffer += state["log"]
        with status:
            if state["log"]:
                print(state["log"], end="")
        if not state["running"]:
            break
        await asyncio.sleep(1)
    for line in reversed(buffer.splitlines()):
        try:
            result = json.loads(line)
        except ValueError:
            continue
        if isinstance(result, dict) and result.get("report_path"):
            path = html.escape(result["report_path"], quote=True)
            with status:
                display(HTML(f'报告：<a href="files/{path}" target="_blank">{path}</a>'))
            break


def notebook_ui(output_root: str | Path, *, dataset_name: str, catalog: str):
    import asyncio
    import html
    from urllib.parse import quote
    import ipywidgets as widgets
    from IPython.display import HTML, display

    selection = widgets.Textarea(description="输入文件", placeholder="每行一个路径", continuous_update=False)
    force = widgets.Checkbox(description="强制重新扫描", value=False)
    status = widgets.Output()
    run = widgets.Button(description="开始扫描")

    def on_selection(change):
        paths = [line.strip() for line in change["new"].splitlines() if line.strip()]
        with status:
            status.clear_output()
            if not paths:
                return
            try:
                match = inspect_selection(paths, catalog=catalog)
                if match:
                    path = html.escape(match.report_path, quote=True)
                    url = quote(match.report_path.lstrip("/"), safe="/")
                    display(HTML(f'已找到历史报告：<a href="/files/{url}" target="_blank">{path}</a>'))
                else:
                    print("没有可复用的历史报告")
            except (OSError, ValueError, RuntimeError) as error:
                print(f"无法检查输入：{error}")

    def on_run(_):
        paths = [line.strip() for line in selection.value.splitlines() if line.strip()]
        if paths:
            task = start_scan(paths, output_root, dataset_name=dataset_name, catalog=catalog,
                              force_rescan=force.value)
            with status:
                print(f"已启动后台任务 PID {task.pid}")
            asyncio.create_task(_monitor(task, status))

    selection.observe(on_selection, names="value")
    run.on_click(on_run)
    view = widgets.VBox([selection, force, run, status])
    display(view)
    return view
