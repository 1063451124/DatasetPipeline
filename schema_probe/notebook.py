"""Notebook controls for background scanning and field-description review."""
import asyncio
import html
import json
from pathlib import Path
from urllib.parse import quote

from .task import poll_task, start_task
from .inputs import parse_id_group


def start_scan(selection: list[str], output_root: str | Path, *, dataset_name: str,
               catalog: str, force_rescan: bool = False, mode: str = "full",
               sample_percent: float = 1.0, id_inputs: list[list[str]] | None = None,
               threads: int = 1, sniff_rows: int = 20480, evidence_max_chars: int = 512):
    args = ["scan", *selection, "--output", str(output_root), "--dataset-name", dataset_name,
            "--catalog", catalog, "--mode", mode, "--sample-percent", str(sample_percent),
            "--threads", str(threads), "--sniff-rows", str(sniff_rows),
            "--evidence-max-chars", str(evidence_max_chars)]
    for group in id_inputs or []:
        args.extend(["--id-input", json.dumps(group, ensure_ascii=False)])
    if force_rescan:
        args.append("--force-rescan")
    return start_task(args, output_root)


def poll_scan(task, offset: int = 0):
    return poll_task(task, offset)


def inspect_selection(selection: list[str], *, catalog: str, mode: str = "full",
                      sample_percent: float = 1.0, evidence_max_chars: int = 512,
                      id_inputs: list[list[str]] | None = None,
                      threads: int = 1, sniff_rows: int = 20480,
                      force_rescan: bool = False):
    if force_rescan:
        return None
    import duckdb
    from dataclasses import asdict
    from dataset_catalog import open_catalog
    from .runner import ENGINE_VERSION, params_fingerprint, _identity, _LockedCatalog
    from .source import content_fingerprint, prepare_files, resolve_files

    store = open_catalog(catalog)
    if not catalog.startswith(("postgres://", "postgresql://")):
        store = _LockedCatalog(store, catalog)
    store.ensure_schema()
    selected = selection[0] if len(selection) == 1 else selection
    inputs = prepare_files(resolve_files(selected), sniff_rows=sniff_rows, threads=threads)
    inputs, _ = _identity(inputs, store, None)
    fingerprint = params_fingerprint(
        mode, sample_percent, evidence_max_chars, id_inputs, ENGINE_VERSION,
        duckdb.__version__, [asdict(parser) for parser in inputs.parsers],
    )
    return store.find_latest_observation(content_fingerprint(inputs.snapshots), fingerprint)


def _report_display(report_path: str | Path, jupyter_root: str | Path | None,
                    report_data: dict | None = None):
    from IPython.display import HTML, display
    from .models import read_report

    path = Path(report_path).expanduser().resolve()
    if report_data is None:
        report_data = read_report(path).to_dict()
    summary = (f"数据集：{report_data['dataset_id']}，模式：{report_data['scan']['mode']}，"
               f"探查行数：{report_data['scan']['rows_profiled']}，"
               f"观测 ID：{report_data['observation_id']}")
    if jupyter_root is not None:
        root = Path(jupyter_root).expanduser().resolve()
        if path.is_relative_to(root):
            relative = path.relative_to(root).as_posix()
            display(HTML(f'<a href="/files/{quote(relative, safe="/")}" target="_blank">'
                         f'{html.escape(str(path))}</a>'))
            print(summary)
            return
    print(f"报告路径：{path}")
    print(summary)


async def _monitor(task, status, jupyter_root, current, generation):
    offset = 0
    while True:
        state = poll_scan(task, offset)
        offset = state["offset"]
        if state["log"] and generation == current["generation"]:
            with status:
                print(state["log"], end="")
        if not state["running"]:
            break
        await asyncio.sleep(1)
    if generation != current["generation"]:
        return
    with status:
        if "form_snapshot" in current and current["form_snapshot"]() != current.get("snapshot"):
            current["report"] = None
            print("表单已更改，请重新检查或扫描")
            return
        if state["returncode"] != 0:
            print(f"扫描失败，退出码 {state['returncode']}")
            return
        result = state["result"]
        if not isinstance(result, dict) or not result.get("report_path"):
            print("扫描失败：任务未返回报告路径")
            return
        current["report"] = result["report_path"]
        _report_display(result["report_path"], jupyter_root)


def notebook_ui(output_root: str | Path, *, dataset_name: str, catalog: str,
                jupyter_root: str | Path | None = None):
    import ipywidgets as widgets
    from IPython.display import display
    from .export_xlsx import export_review_xlsx, import_review_xlsx

    selection = widgets.Textarea(description="输入文件", placeholder="每行一个路径", continuous_update=False)
    mode = widgets.Dropdown(description="扫描模式", options=["full", "sample"], value="full")
    percent = widgets.FloatText(description="抽样比例(%)", value=1.0)
    ids = widgets.Textarea(description="ID 检查列", placeholder="每行一组，组内逗号分隔", continuous_update=False)
    threads = widgets.IntText(description="线程数", value=1)
    sniff = widgets.IntText(description="嗅探行数", value=20480)
    limit = widgets.IntText(description="证据长度", value=512)
    force = widgets.Checkbox(description="强制重新扫描", value=False)
    status = widgets.Output()
    check = widgets.Button(description="检查历史报告")
    run = widgets.Button(description="开始扫描")
    export = widgets.Button(description="导出评审 Excel")
    upload = widgets.FileUpload(description="上传回填 Excel", accept=".xlsx", multiple=False)
    current = {"report": None, "generation": 0}

    def form_snapshot():
        return tuple(widget.value for widget in (selection, mode, percent, ids, threads, sniff, limit, force))

    current["form_snapshot"] = form_snapshot

    def report_ready():
        if current.get("snapshot") != form_snapshot():
            current["report"] = None
            print("表单已更改，请重新检查或扫描")
            return False
        if not current["report"]:
            print("请先选择或生成报告")
            return False
        return True

    def parameters():
        groups = [parse_id_group(line) for line in ids.value.splitlines() if line.strip()]
        return {"mode": mode.value, "sample_percent": percent.value, "id_inputs": groups,
                "threads": threads.value, "sniff_rows": sniff.value, "evidence_max_chars": limit.value,
                "force_rescan": force.value}

    def on_selection(change):
        from .runner import _valid_cached_file
        current["generation"] += 1
        current["report"] = None
        current["snapshot"] = form_snapshot()
        paths = [line.strip() for line in selection.value.splitlines() if line.strip()]
        with status:
            status.clear_output()
            current["report"] = None
            if not paths:
                return
            try:
                match = inspect_selection(paths, catalog=catalog, **parameters())
                if match:
                    if _valid_cached_file(Path(match.report_path), match):
                        current["report"] = match.report_path
                        _report_display(match.report_path, jupyter_root, match.report_json)
                    else:
                        print("历史报告磁盘文件缺失或损坏，请点击开始扫描以从台账自动恢复")
                else:
                    print("没有可复用的历史报告")
            except (OSError, ValueError, RuntimeError) as error:
                print(f"无法检查输入：{error}")

    def on_run(_):
        current["generation"] += 1
        current["report"] = None
        current["snapshot"] = form_snapshot()
        generation = current["generation"]
        paths = [line.strip() for line in selection.value.splitlines() if line.strip()]
        if paths:
            task = start_scan(paths, output_root, dataset_name=dataset_name, catalog=catalog,
                              **parameters())
            with status:
                print(f"已启动后台任务 PID {getattr(task, 'pid', 'unknown')}")
            asyncio.create_task(_monitor(task, status, jupyter_root, current, generation))

    def on_export(_):
        with status:
            if not report_ready():
                return
            print(f"Excel：{export_review_xlsx(current['report'])}")

    def on_upload(change):
        with status:
            if not report_ready():
                return
            for file in change["new"]:
                output, count = import_review_xlsx(current["report"], bytes(file["content"]))
                print(f"已回填 {count} 个字段，报告：{output}")

    check.on_click(on_selection)
    run.on_click(on_run)
    export.on_click(on_export)
    upload.observe(on_upload, names="value")
    view = widgets.VBox([selection, mode, percent, ids, threads, sniff, limit, force, check, run, export, upload, status])
    display(view)
    return view
