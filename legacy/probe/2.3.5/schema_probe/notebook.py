"""Jupyter controls and observation display."""
import asyncio
from base64 import b64encode
from html import escape
from typing import TYPE_CHECKING

from .local_task import start_task, stop_task, task_status
from .report import read_report
from .report_csv import import_description_file
from .report_html import STYLES, export_html, render_report_body
from .report_xlsx import export_review_xlsx
from .scan import create_run, list_runs

if TYPE_CHECKING:
    import ipywidgets


def show_probe() -> "ipywidgets.Widget":
    import ipywidgets as widgets

    source = widgets.Textarea(description="输入数据", placeholder="CSV 或 Parquet 文件、目录、通配符，或每行一个文件")
    output = widgets.Text(description="输出目录", placeholder="工程外目录")
    dataset = widgets.Text(description="数据集")
    mode = widgets.Dropdown(description="模式", options=[("Full", "full"), ("Sample", "sample")])
    percent = widgets.FloatText(description="抽样 %", value=1, disabled=True)
    threads = widgets.BoundedIntText(description="线程", min=1, max=1024, value=1)
    id_inputs = widgets.Textarea(description="ID 原始字段", placeholder="全量可选。每行一组，组内列名用逗号分隔")
    start = widgets.Button(description="开始扫描", button_style="primary")
    resume = widgets.Button(description="续作")
    stop = widgets.Button(description="停止")
    refresh = widgets.Button(description="刷新运行")
    saved = widgets.Dropdown(description="运行")
    report_path = widgets.Text(description="报告文件", placeholder="也可以直接填写独立报告路径")
    open_report = widgets.Button(description="打开报告")
    export = widgets.Button(description="导出 HTML")
    export_xlsx = widgets.Button(description="导出 Excel 报告")
    review_upload = widgets.FileUpload(accept=".xlsx,.csv,.html,.htm", description="选择已填写文件", multiple=False,
                                       layout=widgets.Layout(width="auto"))
    apply_review = widgets.Button(description="回填字段描述")
    report_action = widgets.HTML()
    progress = widgets.HTML()
    log = widgets.Textarea(disabled=True, layout=widgets.Layout(width="100%", height="130px"))
    view = widgets.VBox()
    watcher = None

    # Widget callbacks route to existing operations and render their responses.
    def refresh_choices(_=None):
        previous = saved.value
        entries = list_runs(output.value) if output.value.strip() else []
        saved.options = [(f"{item['dataset_id']} | {item['status']} | {item['created_at'][:19]}", item["run_dir"])
                         for item in entries]
        if previous in [path for _, path in saved.options]:
            saved.value = previous

    def display_path(path):
        report_path.value = path
        view.children = (render_report(read_report(path)),)

    async def watch(path):
        try:
            while True:
                status = task_status(path)
                finished, total = status["completed_partitions"], status["total_partitions"]
                info = f"{status['status']} · {finished}/{total} 分片"
                if status["current_partition"]:
                    info += " · " + status["current_partition"]
                if status["error"]:
                    info += " · " + status["error"]
                progress.value = escape(info)
                log.value = status["log"]
                if not status["active"]:
                    if status.get("report_path"):
                        display_path(status["report_path"])
                        if status.get("html_export_error"):
                            report_action.value = "自动导出 HTML 失败 · " + escape(status["html_export_error"])
                        if status.get("reused"):
                            sources = ", ".join(item["path"] for item in status["input_binding"])
                            progress.value += "<br>复用报告，本次输入：" + escape(sources)
                    refresh_choices()
                    break
                await asyncio.sleep(1)
        except (OSError, ValueError, RuntimeError) as error:
            progress.value = escape(str(error))
        finally:
            start.disabled = resume.disabled = False

    def handle_click(button):
        nonlocal watcher
        try:
            if button is open_report:
                display_path(report_path.value.strip())
                return
            if button in (export, export_xlsx, apply_review) and not report_path.value.strip():
                raise ValueError("请先选择或填写原报告路径")
            if button in (export, export_xlsx):
                source_path = report_path.value.strip()
                path = export_html(source_path) if button is export else export_review_xlsx(source_path)
                mime = "text/html" if button is export else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                encoded = b64encode(path.read_bytes()).decode("ascii")
                report_action.value = (
                    f'<a download="{escape(path.name)}" href="data:{mime};base64,{encoded}">下载 {escape(path.name)}</a>'
                    f'<br><code>{escape(str(path))}</code>'
                )
                return
            if button is apply_review:
                if not review_upload.value:
                    raise ValueError("请选择已填写的 Excel、CSV 或 HTML")
                upload = review_upload.value[0]
                path, count = import_description_file(
                    report_path.value.strip(), upload["name"], bytes(upload["content"]),
                )
                report_action.value = f"已生成回填报告（{count:,} 个字段描述）· <code>{escape(str(path))}</code>"
                return
            if button is stop:
                if saved.value:
                    stop_task(saved.value)
                return
            if button is start:
                lines = [line.strip() for line in source.value.splitlines() if line.strip()]
                if not output.value.strip():
                    raise ValueError("请填写输出目录")
                path = create_run(
                    lines[0] if len(lines) == 1 else lines, output.value.strip(),
                    dataset_id=dataset.value.strip(), mode=mode.value,
                    sample_percent=percent.value, threads=threads.value,
                    id_inputs=[[name.strip() for name in row.split(",")]
                               for row in id_inputs.value.splitlines() if row.strip()] if mode.value == "full" else None,
                )
                refresh_choices()
                saved.value = path
            else:
                path = saved.value
                if not path:
                    raise ValueError("请选择一个运行")
            start_task(path)
            if watcher is not None and not watcher.done():
                watcher.cancel()
            start.disabled = resume.disabled = True
            watcher = asyncio.get_running_loop().create_task(watch(path))
        except (OSError, ValueError, RuntimeError) as error:
            if button in (export, export_xlsx, apply_review):
                report_action.value = escape(str(error))
            else:
                start.disabled = resume.disabled = False
                progress.value = escape(str(error))

    def pick_run(change):
        path = change["new"]
        if path:
            status = task_status(path)
            report_path.value = status.get("report_path") or ""

    def toggle_sample(change):
        percent.disabled = change["new"] != "sample"
        id_inputs.disabled = change["new"] == "sample"

    report_path.observe(lambda change: setattr(report_action, "value", ""), names="value")
    mode.observe(toggle_sample, names="value")
    saved.observe(pick_run, names="value")
    refresh.on_click(refresh_choices)
    for button in (start, resume, stop, open_report, export, export_xlsx, apply_review):
        button.on_click(handle_click)
    options = widgets.Accordion(children=[id_inputs], selected_index=None)
    options.set_title(0, "ID 源字段重复检查（Full 可选）")
    return widgets.VBox([
        source, output, dataset, widgets.HBox([mode, percent, threads]),
        widgets.HBox([start, resume, stop, refresh]), saved,
        widgets.HBox([report_path, open_report, export, export_xlsx]),
        widgets.HBox([review_upload, apply_review]), report_action, progress, log, view, options,
    ])


def render_report(report: dict) -> "ipywidgets.Widget":
    import ipywidgets as widgets

    return widgets.HTML("<style>" + STYLES + '</style><div class="probe-report">'
                        + render_report_body(report) + "</div>", layout=widgets.Layout(width="100%"))
