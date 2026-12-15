"""Notebook controls for background scanning, inline report viewing, and description review."""
import asyncio
import html
import json
from pathlib import Path
from urllib.parse import quote

from .inputs import parse_id_group
from .task import poll_task, read_task, start_task, stop_task


def start_scan(selection: list[str], output_root: str | Path, *, dataset_name: str,
               catalog: str, force_rescan: bool = False, mode: str = "full",
               sample_percent: float = 1.0, id_inputs: list[list[str]] | None = None,
               threads: int = 8, sniff_rows: int = 20480, evidence_max_chars: int = 512):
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
                      threads: int = 8, sniff_rows: int = 20480,
                      force_rescan: bool = False):
    if force_rescan:
        return None
    if mode == "sample":
        return None
    from dataclasses import asdict
    import duckdb
    from dataset_catalog import open_catalog
    from .runner import ENGINE_VERSION, _LockedCatalog, _identity, params_fingerprint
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


def _clean_path(raw: str) -> str:
    text = raw.strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ('"', "'"):
        text = text[1:-1].strip()
    return text


def _path_link_html(target: str | Path, jupyter_root: str | Path | None) -> tuple[Path, str]:
    path = Path(target).expanduser().resolve()
    label = html.escape(str(path))
    if jupyter_root is not None:
        root = Path(jupyter_root).expanduser().resolve()
        if path.is_relative_to(root):
            relative = path.relative_to(root).as_posix()
            href = html.escape("/files/" + quote(relative, safe="/"), quote=True)
            return path, f'<a href="{href}" target="_blank">{label}</a>'
    return path, label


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


def _format_progress(p):
    return (f"任务 {p['task_id']}  PID {p.get('pid', '?')}  阶段 {p['phase']}  状态 {p['state']}  存活 {p['alive']}\n"
            f"字节 {p['bytes_read']}  分片 {p['shards_done']}/{p['shards_total']}  行 {p['rows_scanned']}\n"
            f"{p['mb_per_second']:.2f} MB/s  {p['rows_per_second']:.1f} rows/s  "
            f"耗时 {p['elapsed_seconds']:.1f}s  心跳 {p['heartbeat']}")


def _show_progress(widget, text, error=False, extra_html=""):
    style = "white-space:pre-wrap"
    if error:
        style += ";border-left:4px solid #d32f2f;background:#fff5f5;color:#b71c1c;padding:8px"
    widget.value = f'<pre style="{style}">' + html.escape(text) + "</pre>" + extra_html


def _show_report_progress(widget, text, report_path, jupyter_root):
    from .models import read_report

    path, label = _path_link_html(report_path, jupyter_root)
    summary = ""
    try:
        report = read_report(path)
        summary = (f"数据集：{report.dataset_id}，模式：{report.scan.mode}，"
                   f"探查行数：{report.scan.rows_profiled}，观测 ID：{report.observation_id}")
    except (OSError, ValueError, KeyError, TypeError):
        pass
    widget.value = ('<pre style="white-space:pre-wrap">' + html.escape(text) + "</pre>"
                    + "<div>报告路径：" + label + "</div>"
                    + ("<div>" + html.escape(summary) + "</div>" if summary else ""))


def _render_inline_report(report_or_path, widget) -> None:
    if widget is None:
        return
    if report_or_path is None:
        widget.value = ""
        return
    from .models import read_report
    from .report_html import render_report_html

    try:
        report = read_report(report_or_path) if isinstance(report_or_path, (str, Path)) else report_or_path
        widget.value = render_report_html(report)
    except (OSError, ValueError, KeyError, TypeError):
        widget.value = ""


def _log_tail(output_root, identifier, full=False, suffix="stderr.log"):
    path = Path(output_root).expanduser().resolve() / ".tasks" / f"{identifier}.{suffix}"
    try:
        with path.open("rb") as stream:
            stream.seek(0, 2)
            stream.seek(0 if full else max(0, stream.tell() - 65536))
            return stream.read().decode("utf-8", errors="replace")
    except OSError:
        return ""


async def _monitor(task, status, jupyter_root, current, generation, progress_html=None):
    offset = 0
    log_tail = ""
    hidden_log = ""
    report_view = current.get("report_view_widget")
    report_path_widget = current.get("report_path_widget")
    while True:
        try:
            state = poll_scan(task, offset)
        except (OSError, json.JSONDecodeError):
            if generation != current["generation"]:
                return
            process = getattr(task, "process", None)
            returncode = process.poll() if process is not None else None
            if returncode is not None:
                state = {"running": False, "returncode": returncode, "result": None,
                         "offset": offset, "log": "", "progress": None}
                break
            await asyncio.sleep(1)
            continue
        offset = state["offset"]
        log_tail = (log_tail + state["log"])[-65536:]
        if state.get("progress") and generation == current["generation"]:
            hidden_log = (hidden_log + state["log"])[-65536:]
            p = state["progress"]
            if progress_html is not None:
                failed = p.get("state") == "failed" or (not p.get("alive", True) and p.get("state") != "completed")
                _show_progress(progress_html, _format_progress(p) + ("\n" + log_tail if log_tail else ""), error=failed)
            else:
                with status:
                    status.clear_output(wait=True)
                    print(_format_progress(p))
        elif state["log"] and generation == current["generation"]:
            if progress_html is not None:
                _show_progress(progress_html, log_tail)
            with status:
                print(state["log"], end="")
        if not state["running"]:
            break
        await asyncio.sleep(1)
    if generation != current["generation"]:
        return
    with status:
        if state["returncode"] != 0:
            current["report"] = None
            _render_inline_report(None, report_view)
            if progress_html is not None:
                progress = state.get("progress") or {}
                pid = progress.get("pid", getattr(task, "pid", "?"))
                details = (_format_progress(progress) + "\n" if progress else "") + f"扫描失败（PID {pid}, 退出码 {state['returncode']}）：后台进程已退出"
                details += f"\n扫描失败，退出码 {state['returncode']}"
                if progress.get("error"):
                    details += "\n错误摘要：" + str(progress["error"])
                for attr, title in (("log_path", "stderr"), ("result_path", "stdout")):
                    try:
                        contents = getattr(task, attr).read_text(encoding="utf8", errors="replace")
                    except (AttributeError, OSError):
                        contents = log_tail if attr == "log_path" else ""
                    if contents:
                        details += f"\n{title}：\n" + contents
                _show_progress(progress_html, details, error=True)
            print(f"扫描失败，退出码 {state['returncode']}")
            error = (state.get("progress") or {}).get("error")
            if error:
                print(f"错误摘要：{error}")
            if hidden_log:
                print(f"日志尾部：\n{hidden_log}", end="")
            return
        if "form_snapshot" in current and current["form_snapshot"]() != current.get("snapshot"):
            current["report"] = None
            _render_inline_report(None, report_view)
            if progress_html is not None:
                prefix = _format_progress(state["progress"]) + "\n" if state.get("progress") else ""
                _show_progress(progress_html, prefix + "表单已更改，请重新检查或扫描", error=True)
            print("表单已更改，请重新检查或扫描")
            return
        result = state["result"]
        if not isinstance(result, dict) or not result.get("report_path"):
            current["report"] = None
            _render_inline_report(None, report_view)
            if progress_html is not None:
                prefix = _format_progress(state["progress"]) + "\n" if state.get("progress") else ""
                _show_progress(progress_html, prefix + "扫描失败：任务未返回报告路径", error=True)
            print("扫描失败：任务未返回报告路径")
            return
        current["report"] = result["report_path"]
        if report_path_widget is not None:
            report_path_widget.value = result["report_path"]
        if progress_html is not None:
            prefix = _format_progress(state["progress"]) if state.get("progress") else log_tail
            _show_report_progress(progress_html, prefix, result["report_path"], jupyter_root)
        try:
            _report_display(result["report_path"], jupyter_root)
        except OSError:
            print(f"报告路径：{result['report_path']}")
        _render_inline_report(result["report_path"], report_view)


def notebook_ui(output_root: str | Path, *, dataset_name: str, catalog: str,
                jupyter_root: str | Path | None = None):
    import ipywidgets as widgets
    from .export_xlsx import export_review_xlsx
    from .models import read_report
    from .report_csv import import_description_file
    from .report_html import export_html

    selection = widgets.Textarea(
        description="输入文件",
        placeholder="CSV/Parquet 文件、目录、通配符，或每行一个路径",
        continuous_update=False,
    )
    mode = widgets.Dropdown(description="扫描模式", options=["full", "sample"], value="full")
    percent = widgets.FloatText(description="抽样比例(%)", value=1.0, disabled=True)
    ids = widgets.Textarea(
        description="ID 检查列",
        placeholder="全量模式可选，每行一组，组内逗号分隔",
        continuous_update=False,
    )
    threads = widgets.IntText(description="线程数", value=8)
    sniff = widgets.IntText(description="嗅探行数", value=20480)
    limit = widgets.IntText(description="证据长度", value=512)
    force = widgets.Checkbox(description="强制重新扫描", value=False)
    check = widgets.Button(description="检查历史报告")
    run = widgets.Button(description="开始扫描")
    export = widgets.Button(description="导出评审 Excel")
    upload = widgets.FileUpload(description="上传回填文件", accept=".xlsx,.html,.htm,.csv", multiple=False)

    status = widgets.Output()
    progress_html = widgets.HTML()
    task_id = widgets.Text(description="任务 ID")
    reconnect = widgets.Button(description="刷新 / 重连进度")
    stop = widgets.Button(description="停止扫描")
    task_controls_hbox = widgets.HBox([task_id, reconnect, stop])

    report_path = widgets.Text(description="报告路径", placeholder="可直接填写 probe_report.json 路径")
    open_report = widgets.Button(description="打开报告")
    export_html_btn = widgets.Button(description="导出 HTML")
    report_controls_hbox = widgets.HBox([report_path, open_report, export_html_btn])

    report_view_widget = widgets.HTML(layout=widgets.Layout(width="100%"))
    current = {
        "report": None,
        "generation": 0,
        "report_view_widget": report_view_widget,
        "report_path_widget": report_path,
    }

    def feedback(message, error=False, extra_html=""):
        _show_progress(progress_html, message, error=error, extra_html=extra_html)
        print(message)

    def show_artifact_feedback(label: str, artifact_path: Path):
        resolved, link = _path_link_html(artifact_path, jupyter_root)
        extra = f"<div>{html.escape(label)}：{link}</div>"
        _show_progress(progress_html, f"{label}：{resolved}", error=False, extra_html=extra)
        print(f"{label}：{resolved}")

    def form_snapshot():
        return tuple(widget.value for widget in (selection, mode, percent, ids, threads, sniff, limit, force))

    current["form_snapshot"] = form_snapshot

    def report_ready():
        if current.get("snapshot") is not None and current["snapshot"] != form_snapshot():
            current["report"] = None
            _render_inline_report(None, report_view_widget)
            feedback("表单已更改，请重新检查或扫描", error=True)
            return False
        if not current["report"]:
            feedback("请先选择或生成报告", error=True)
            return False
        return True

    def parameters():
        groups = [parse_id_group(line) for line in ids.value.splitlines() if line.strip()]
        return {"mode": mode.value, "sample_percent": percent.value, "id_inputs": groups,
                "threads": threads.value, "sniff_rows": sniff.value, "evidence_max_chars": limit.value,
                "force_rescan": force.value}

    def toggle_sample(change):
        is_sample = change["new"] == "sample"
        percent.disabled = not is_sample
        ids.disabled = is_sample

    def on_selection(_):
        current["generation"] += 1
        current["report"] = None
        current["snapshot"] = form_snapshot()
        progress_html.value = ""
        _render_inline_report(None, report_view_widget)
        paths = [_clean_path(line) for line in selection.value.splitlines() if _clean_path(line)]
        with status:
            status.clear_output()
            current["report"] = None
            if not paths:
                feedback("无法检查输入：请先填写输入文件路径", error=True)
                return
            try:
                from .runner import _valid_cached_file
                match = inspect_selection(paths, catalog=catalog, **parameters())
                if match:
                    if _valid_cached_file(Path(match.report_path), match):
                        current["report"] = match.report_path
                        report_path.value = match.report_path
                        _show_report_progress(progress_html, "已找到历史报告", match.report_path, jupyter_root)
                        _report_display(match.report_path, jupyter_root, match.report_json)
                        _render_inline_report(match.report_json, report_view_widget)
                    else:
                        feedback("历史报告磁盘文件缺失或损坏，请点击开始扫描以从台账自动恢复", error=True)
                else:
                    feedback("没有可复用的历史报告")
            except Exception as error:
                feedback(f"无法检查输入：{error}", error=True)

    def on_run(_):
        current["generation"] += 1
        current["report"] = None
        current["snapshot"] = form_snapshot()
        generation = current["generation"]
        _render_inline_report(None, report_view_widget)
        with status:
            status.clear_output()
        paths = [_clean_path(line) for line in selection.value.splitlines() if _clean_path(line)]
        if not paths:
            with status:
                feedback("无法启动扫描：请先填写输入文件路径", error=True)
            return
        try:
            task = start_scan(paths, output_root, dataset_name=dataset_name, catalog=catalog,
                              **parameters())
            task_id.value = getattr(task, "task_id", "")
            _show_progress(progress_html, f"已启动后台任务 PID {getattr(task, 'pid', 'unknown')} · 正在初始化...")
            asyncio.create_task(_monitor(task, status, jupyter_root, current, generation, progress_html))
        except Exception as error:
            with status:
                feedback(f"启动扫描失败：{type(error).__name__}: {error}", error=True)

    def on_open_report(_):
        current["generation"] += 1
        with status:
            status.clear_output()
            raw = _clean_path(report_path.value)
            if not raw:
                feedback("请先填写报告路径", error=True)
                return
            try:
                resolved = Path(raw).expanduser().resolve()
                report = read_report(resolved)
                current["report"] = str(resolved)
                current["snapshot"] = None
                report_path.value = str(resolved)
                _show_report_progress(progress_html, "已打开历史报告", resolved, jupyter_root)
                _report_display(resolved, jupyter_root, report.to_dict())
                _render_inline_report(report, report_view_widget)
            except Exception as error:
                current["report"] = None
                _render_inline_report(None, report_view_widget)
                feedback(f"打开报告失败：{type(error).__name__}: {error}", error=True)

    def on_export(_):
        with status:
            try:
                if not report_ready():
                    return
                show_artifact_feedback("Excel", export_review_xlsx(current["report"]))
            except Exception as error:
                feedback(f"导出失败：{type(error).__name__}: {error}", error=True)

    def on_export_html(_):
        with status:
            try:
                if not report_ready():
                    return
                show_artifact_feedback("HTML", export_html(current["report"]))
            except Exception as error:
                feedback(f"导出 HTML 失败：{type(error).__name__}: {error}", error=True)

    def on_upload(change):
        if not change["new"]:
            return
        with status:
            try:
                if not report_ready():
                    return
                for file in change["new"]:
                    output, count = import_description_file(
                        current["report"], file["name"], bytes(file["content"]),
                    )
                    current["report"] = str(output)
                    current["snapshot"] = None
                    report_path.value = str(output)
                    resolved, link = _path_link_html(output, jupyter_root)
                    _show_progress(
                        progress_html,
                        f"已回填 {count} 个字段，报告：{resolved}",
                        extra_html=f"<div>已回填 {count} 个字段，报告：{link}</div>",
                    )
                    print(f"已回填 {count} 个字段，报告：{resolved}")
                    _render_inline_report(output, report_view_widget)
            except Exception as error:
                feedback(f"回填失败：{type(error).__name__}: {error}", error=True)

    def refresh_progress(identifier):
        state = read_task(output_root, identifier)
        text = _format_progress(state) if state else "任务状态尚不可用"
        if state and state.get("error"):
            text += "\n错误摘要：" + str(state["error"])
        failed = bool(state and (state.get("state") == "failed" or
                                 (not state.get("alive", True) and state.get("state") != "completed")))
        log = _log_tail(output_root, identifier, full=failed)
        if log:
            text += "\n日志尾部：\n" + log
        if failed:
            stdout = _log_tail(output_root, identifier, full=True, suffix="stdout.json")
            if stdout:
                text += "\nstdout：\n" + stdout
        if not failed and state and isinstance(state.get("result"), dict) and state["result"].get("report_path"):
            _show_report_progress(progress_html, text, state["result"]["report_path"], jupyter_root)
        else:
            _show_progress(progress_html, text, error=failed)
        return state

    async def monitor_reconnected(identifier, generation):
        while generation == current["generation"]:
            try:
                state = refresh_progress(identifier)
            except (OSError, ValueError) as error:
                _show_progress(progress_html, f"查询暂不可用：{error}")
                await asyncio.sleep(1)
                continue
            with status:
                if state and state["state"] == "completed":
                    if form_snapshot() != current.get("snapshot"):
                        current["report"] = None
                        _render_inline_report(None, report_view_widget)
                        progress_html.value += "<div>表单已更改，请重新检查或扫描</div>"
                        print("表单已更改，请重新检查或扫描")
                        return
                    if not isinstance(state.get("result"), dict) or not state["result"].get("report_path"):
                        current["report"] = None
                        _render_inline_report(None, report_view_widget)
                        progress_html.value += "<div>扫描失败：任务未返回报告路径</div>"
                        print("扫描失败：任务未返回报告路径")
                        return
                    found_report = state["result"]["report_path"]
                    current["report"] = found_report
                    report_path.value = found_report
                    try:
                        _report_display(found_report, jupyter_root)
                    except OSError:
                        print(f"报告路径：{found_report}")
                    _render_inline_report(found_report, report_view_widget)
                    print("请重新检查当前表单后再导出或回填。")
            if state and state["state"] != "running":
                return
            await asyncio.sleep(1)

    def on_reconnect(_):
        current["generation"] += 1
        current["report"] = None
        current["snapshot"] = form_snapshot()
        _render_inline_report(None, report_view_widget)
        try:
            state = refresh_progress(task_id.value)
        except (OSError, ValueError) as error:
            _show_progress(progress_html, f"查询失败：{error}")
            return
        if state is None or state["state"] == "running":
            asyncio.create_task(monitor_reconnected(task_id.value, current["generation"]))
        elif state["state"] == "completed" and isinstance(state.get("result"), dict) and state["result"].get("report_path"):
            found_report = state["result"]["report_path"]
            current["report"] = found_report
            report_path.value = found_report
            with status:
                try:
                    _report_display(found_report, jupyter_root)
                except OSError:
                    print(f"报告路径：{found_report}")
                _render_inline_report(found_report, report_view_widget)
        elif state["state"] == "completed":
            progress_html.value += "<div>扫描失败：任务未返回报告路径</div>"
            with status:
                print("扫描失败：任务未返回报告路径")

    def on_stop(_):
        with status:
            try:
                stopped = stop_task(output_root, task_id.value)
                feedback("已请求停止" if stopped else "任务未运行或无法安全识别进程", error=not stopped)
            except Exception as error:
                feedback(f"停止失败：{error}", error=True)

    mode.observe(toggle_sample, names="value")
    check.on_click(on_selection)
    run.on_click(on_run)
    export.on_click(on_export)
    upload.observe(on_upload, names="value")
    reconnect.on_click(on_reconnect)
    stop.on_click(on_stop)
    open_report.on_click(on_open_report)
    export_html_btn.on_click(on_export_html)
    status_panel = widgets.VBox([
        progress_html, task_controls_hbox, report_controls_hbox, report_view_widget, status,
    ])
    view = widgets.VBox([
        selection, mode, percent, ids, threads, sniff, limit, force, check, run, export, upload, status_panel,
    ])
    return view
