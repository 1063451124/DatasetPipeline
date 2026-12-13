"""Notebook controls for the public Ingestion workflow."""

import asyncio
import copy
import json
import re
import sys
from collections import deque
from datetime import datetime, timedelta, timezone
from html import escape
from pathlib import Path

from . import ingest, review, source


def _task_workspace(path):
    work = path.parent / "ingestion"
    if path.name == "probe_report.json" and path.parent.name == "reviewed" and not work.exists():
        original = path.parent.parent / path.name
        if original.is_file() and path.is_file():
            try:
                left = review.open_report(original)["report"]
            except (OSError, ValueError, KeyError, TypeError):
                return work  # A reviewed report can also be used on its own.
            right = review.open_report(path)["report"]
            if review.same_observation(left, right):
                return original.parent / "ingestion"
    return work


def _next_task_name(work, dataset_id):
    dataset = re.sub(r"[^\w.-]+", "-", dataset_id).strip("._-")[:48].rstrip("._-") or "dataset"
    date = datetime.now(timezone(timedelta(hours=8))).strftime("%Y%m%d")
    prefix = f"{dataset}-{date}"
    used = (
        int(match[1])
        for entry in work.iterdir()
        if (match := re.fullmatch(re.escape(prefix) + r"-([0-9]{3,})", entry.name.removesuffix(".confirmed.json")))
    ) if work.is_dir() else ()
    return f"{prefix}-{max(used, default=0) + 1:03d}"


def _approval_form(widgets, approve, action):
    """Build and freeze an editable proposal. The execution controls receive its approved target and run directory."""
    state = {"observation": None, "fields": [], "selection": {}, "pending": None, "based_on": None,
             "settings": {}}
    wide = widgets.Layout(width="100%")
    description_layout = widgets.Layout(width="100%", height="3.5em")
    style = {"description_width": "initial"}
    yes_no = [("请选择", None), ("写入", True), ("跳过", False)]
    type_options = {
        target: [("请选择", None), *((name, name) for name in sorted(source.target_types(target)))]
        for target in ("mongodb", "duckdb", "postgresql")
    }
    precisions = [("不截断", None), *((str(n), n) for n in range(9))]
    backend = widgets.Dropdown(description="目标类型", options=[("MongoDB", "mongodb"), ("DuckDB", "duckdb"), ("PostgreSQL", "postgresql")], style=style)
    # Clear the credential field once the private task connection has been captured.
    uri = widgets.Password(description="MongoDB URI", placeholder="填入含账号、服务器地址和端口的连接串",
                           layout=widgets.Layout(width="100%"), style=style)
    database_file = widgets.Text(description="DuckDB 文件", layout=widgets.Layout(width="100%"), style=style)
    namespace = widgets.Text(description="目标库", style=style)
    table = widgets.Text(description="集合", style=style)
    metadata_db = widgets.Text(description="元数据库", value="metadata", style=style)
    id_type = widgets.Dropdown(description="表主键类型", options=[("字符串", "string"), ("整数", "integer")], style=style)
    reviewer = widgets.Text(description="审核人", style=style)
    id_mode = widgets.Dropdown(description="主键 _id 生成方式", options=[
        ("直接使用源列值", "source"), ("保留立体信息的规范 SMILES → 哈希", "smiles"),
        ("自动生成 UUID 字符串", "generated"), ("Python 函数生成", "python"),
    ], style=style)
    id_column = widgets.Dropdown(description="主键输入列", style=style)
    quarantine_writes = widgets.Checkbox(description="数据库拒收单条记录时，保存位置并继续", value=True, indent=False)
    submission_index = widgets.Checkbox(description="索引 submission_id", indent=False)
    adaptive = widgets.Checkbox(description="每个数据包结算后自动调整下一包参数", value=True, indent=False)
    pg_write_mode = widgets.Dropdown(
        description="PostgreSQL 写入方式", style=style,
        options=[("自动（优先 COPY）", "auto"), ("COPY", "copy"), ("多行 INSERT", "values")],
    )
    pg_batch_rows = widgets.BoundedIntText(
        description="每批最多行数", min=1, max=10000,
        value=ingest.SINK_DEFAULTS["postgresql"]["batch_rows"], style=style,
    )
    pg_options = widgets.HBox([pg_write_mode, pg_batch_rows])
    column_filter = widgets.Text(description="筛选源列", placeholder="输入部分列名", style=style)
    column_selection = widgets.VBox(layout=widgets.Layout(max_height="170px", overflow="auto"))
    select_visible = widgets.Button(description="勾选筛选结果")
    clear_selection = widgets.Button(description="清空勾选")
    new_object = widgets.Text(description="新建对象字段", placeholder="例如 properties.identity", style=style)
    add_object = widgets.Button(description="添加对象")
    group = widgets.Dropdown(description="目标对象", options=[("顶层", "")], style=style)
    fold = widgets.Button(description="将勾选列移入目标")
    selection_info = widgets.HTML()
    write_selected = widgets.Button(description="所选列设为写入")
    skip_selected = widgets.Button(description="所选列设为跳过")
    derived_column = widgets.Dropdown(description="分子派生源列", style=style)
    builtin_fields = {
        name: (widgets.Checkbox(description=name, indent=False), widgets.Text(value=name, placeholder="目标字段"))
        for name in source.MOLECULE_FIELDS
    }
    advanced = widgets.Textarea(placeholder='可配置 indexes、derived、id、null_tokens、overrides',
                                layout=widgets.Layout(width="100%", height="105px"))
    python_file = widgets.Text(description="自定义 Python 文件", layout=wide, style=style)
    invalid_policy = widgets.Dropdown(description="源行转换错误", options=[("保存出错记录后继续", "quarantine"), ("遇到错误时停止", "stop")], style=style)
    rejected_limit = widgets.BoundedIntText(description="累计允许隔离行数", value=10**9, min=0, max=10**9, style=style)
    evidence_column = widgets.Dropdown(description="探查证据", style=style)
    evidence_view = widgets.HTML()
    fields_view = widgets.VBox()
    advanced_help = widgets.HTML(
        "常规导入可留空。"
        "<ul><li><code>indexes</code> 批准的 MongoDB 索引</li>"
        "<li><code>derived</code> 额外计算的字段，与上面勾选的分子字段一同写入</li>"
        "<li><code>id</code> 自定义主键函数与输入列，需同时选择 Python 主键</li>"
        "<li><code>null_tokens</code> 源文件中按空值处理的字符串</li>"
        "<li><code>overrides</code> 按 Probe 分片 ID 指定文件的新路径</li></ul>"
    )
    advanced_box = widgets.Accordion(children=[widgets.VBox([advanced_help, python_file, advanced])],
                                     titles=["高级规则 JSON"], selected_index=None)
    def filter_columns(_=None):
        keyword = column_filter.value.strip().casefold()
        column_selection.children = tuple(box for name, box in state["selection"].items() if keyword in name.casefold())

    def show_selection(_=None):
        selection_info.value = f"已勾选 {sum(box.value for box in state['selection'].values())} 列"

    def show_evidence(_=None):
        if state["observation"] is None or evidence_column.value is None:
            evidence_view.value = ""
            return
        entry = state["observation"]["report"]["fields"][evidence_column.value]
        details = {key: entry[key] for key in ("description", "candidate", "native", "nested", "evidence")
                   if entry.get(key)}
        evidence_view.value = "<pre>" + escape(json.dumps(details, ensure_ascii=False, indent=2)) + "</pre>" if details else "此字段没有证据样例"

    def show_targets(_=None):
        mongo = backend.value == "mongodb"
        duckdb = backend.value == "duckdb"
        uri.description = "MongoDB URI" if mongo else "PostgreSQL DSN"
        uri.layout.display = "none" if duckdb else ""
        database_file.layout.display = "" if duckdb else "none"
        id_type.layout.display = "none" if mongo else ""
        submission_index.layout.display = "" if mongo else "none"
        pg_options.layout.display = "" if backend.value == "postgresql" else "none"
        namespace.description = "目标库" if mongo else "目标 Schema"
        table.description = "集合" if mongo else "表"
        metadata_db.description = "元数据库" if mongo else "元数据 Schema"
        allowed_types = source.target_types(backend.value)
        for _, _, _, kind, *_ in state["fields"]:
            value = kind.value
            kind.options = type_options[backend.value]
            kind.value = value if value in allowed_types else None

    def load(observation, *, based_on=None, inherited=None, settings=None, metadata_name="metadata"):
        columns = observation["report"]["columns"]
        existing_rules = review.inherit_rules(observation, inherited) if inherited else observation["draft"]
        old_target = existing_rules["target"]
        old_id = existing_rules["id"]
        backend.value = old_target.get("backend", "mongodb")
        invalid_policy.value = existing_rules["on_invalid"]
        rejected_limit.value = (settings or {}).get("max_rejected", 10**9)
        namespace.value = table.value = uri.value = database_file.value = ""
        namespace.value = old_target.get("database", old_target.get("schema", ""))
        table.value = old_target.get("collection", old_target.get("table", ""))
        id_type.value = old_target.get("id_type", "string")
        metadata_db.value = metadata_name
        submission_index.value = False
        pg_settings = (settings or {}) if backend.value == "postgresql" else {}
        pg_write_mode.value = pg_settings.get("postgres_write_mode", "auto")
        pg_batch_rows.value = pg_settings.get("batch_rows", ingest.SINK_DEFAULTS["postgresql"]["batch_rows"])
        quarantine_writes.value = (settings or {}).get("quarantine_write_errors", True)
        adaptive.value = (settings or {}).get("adaptive_tuning", True)
        state.update(observation=observation, fields=[], pending=None, based_on=based_on, settings=settings or {},
                     target_description=old_target.get("description"), original_backend=backend.value)
        id_column.options = [("请选择", None), *((name, name) for name in columns)]
        id_mode.value = old_id.get("mode", "source")
        id_column.value = old_id.get("source")
        evidence_column.options = columns
        state["selection"] = {name: widgets.Checkbox(description=name, indent=False) for name in columns}
        for box in state["selection"].values():
            box.observe(show_selection, names="value")
        column_filter.value = ""
        filter_columns()
        show_selection()
        derived_column.options = id_column.options
        derived_column.value = "smiles" if "smiles" in columns else None
        for name, (chosen, path_text) in builtin_fields.items():
            chosen.value = False
            path_text.value = name
        extra_rules = {}
        if inherited:
            builtins = existing_rules["derived"]
            if (builtins and all("builtin" in field and "description" not in field for field in builtins)
                    and len({field["source"] for field in builtins}) == 1
                    and len({field["builtin"] for field in builtins}) == len(builtins)):
                derived_column.value = builtins[0]["source"]
                for field in builtins:
                    chosen, path_text = builtin_fields[field["builtin"]]
                    chosen.value, path_text.value = True, ".".join(field["path"])
            elif builtins:
                extra_rules["derived"] = builtins
            if old_id["mode"] == "python":
                extra_rules["id"] = old_id
            if existing_rules["indexes"]:
                extra_rules["indexes"] = existing_rules["indexes"]
            if existing_rules["null_tokens"] != observation["draft"]["null_tokens"]:
                extra_rules["null_tokens"] = existing_rules["null_tokens"]
            overrides = {item["partition_id"]: item["path"] for item in inherited["inputs"]
                         if item["path"] != item["observed_path"]}
            if overrides:
                extra_rules["overrides"] = overrides
        advanced.value = json.dumps(extra_rules, ensure_ascii=False, indent=2) if extra_rules else ""
        python_file.value = ""
        python_file.placeholder = "留空复用原方案已批准的 Python 代码" if inherited and inherited.get("python") else ""
        grid = [
            widgets.Label(title) for title in
            ("源列 / Probe 建议", "操作", "目标字段", "目标类型", "可空", "截断位数", "描述")
        ]
        groups = set()
        for field in existing_rules["fields"]:
            name = field["source"]
            candidate = observation["report"]["fields"][name].get("candidate") or {}
            recommendation = candidate.get("recommended_logical_type")
            available = field.get("type")
            available = available if isinstance(available, str) and available in source.target_types(backend.value) else None
            hint = escape(str(recommendation)) if recommendation else "无类型建议"
            if recommendation and available is None:
                hint += " · 请手动选目标类型"
            label = widgets.HTML(f"{escape(name)}<br><small>{hint}</small>")
            choose = widgets.Dropdown(options=yes_no, value=field.get("write"), layout=wide)
            field_path = field.get("path", [name])
            path_text = widgets.Text(value=".".join(field_path), layout=wide)
            if len(field_path) > 1:
                groups.add(".".join(field_path[:-1]))
            kind = widgets.Dropdown(options=type_options[backend.value], value=available, layout=wide)
            nullable = widgets.Checkbox(value=field.get("nullable", False), indent=False, layout=wide)
            places = widgets.Dropdown(options=precisions, value=field.get("truncate_places") if kind.value == "float64" else None, layout=wide,
                                      disabled=kind.value != "float64")
            kind.observe(lambda change, control=places: setattr(control, "disabled", change["new"] != "float64"),
                         names="value")
            desc = widgets.Textarea(value=field.get("description", ""), layout=description_layout)
            state["fields"].append((field, choose, path_text, kind, nullable, places, desc))
            grid.extend([label, choose, path_text, kind, nullable, places, desc])
        fields_view.children = [widgets.GridBox(grid, layout=widgets.Layout(
            grid_template_columns="minmax(130px,1.1fr) 92px minmax(150px,1.1fr) 120px 52px 100px minmax(180px,1.6fr)",
            grid_gap="4px", min_width="830px"))]
        group.options = [("顶层", ""), *((name, name) for name in sorted(groups))]
        group.value = ""
        new_object.value = ""
        show_evidence()

    def add_group():
        if not state["fields"]:
            raise ValueError("先载入 Probe 报告")
        parts = [part.strip() for part in new_object.value.split(".")]
        if not all(part and not part.startswith("$") and "\x00" not in part for part in parts):
            raise ValueError("填写对象字段路径，例如 properties 或 properties.identity")
        name = ".".join(parts)
        if (name, name) not in group.options:
            group.options = (*group.options, (name, name))
        group.value = name
        new_object.value = ""

    def set_selection(selected):
        controls = column_selection.children if selected else state["selection"].values()
        for box in controls:
            box.value = selected

    def edit_selected(operation):
        selected = {name for name, box in state["selection"].items() if box.value}
        if not selected:
            raise ValueError("先勾选要编辑的源列")
        for field, chosen, target, *_ in state["fields"]:
            if field["source"] in selected:
                if operation == "fold":
                    leaf = target.value.rsplit(".", 1)[-1]
                    target.value = f"{group.value}.{leaf}" if group.value else leaf
                else:
                    chosen.value = operation == "write"
        action_name = f"移入 {group.value or '顶层'}" if operation == "fold" else "设为写入" if operation == "write" else "设为跳过"
        selection_info.value = escape(f"已勾选 {len(selected)} 列 · 已{action_name}")

    def build_rules():
        draft = copy.deepcopy(state["observation"]["draft"])
        draft["on_invalid"] = invalid_policy.value
        mongo = backend.value == "mongodb"
        draft["target"] = ({"database": namespace.value.strip(), "collection": table.value.strip()} if mongo else
                           {"backend": backend.value, "schema": namespace.value.strip(), "table": table.value.strip(),
                            "id_type": id_type.value})
        if state["target_description"] is not None:
            draft["target"]["description"] = state["target_description"]
        draft["id"] = {"mode": id_mode.value}
        if id_mode.value in {"source", "smiles"}:
            draft["id"]["source"] = id_column.value
        rules = json.loads(advanced.value) if advanced.value.strip() else {}
        if not isinstance(rules, dict) or rules.keys() - {"id", "indexes", "derived", "null_tokens", "overrides"}:
            raise ValueError("高级规则支持 id、indexes、derived、null_tokens 和 overrides")
        overrides = rules.pop("overrides", None)
        if id_mode.value == "python" and "id" not in rules:
            raise ValueError("在高级规则中填写 Python 的 id 对象")
        draft["indexes"] = []
        draft.update(rules)
        if "id" in rules and (not isinstance(rules["id"], dict) or rules["id"].get("mode") != id_mode.value):
            raise ValueError("高级规则的 id.mode 须与表单选中的主键方式一致")
        if "id" in rules and id_mode.value in {"source", "smiles"} and rules["id"].get("source") != id_column.value:
            raise ValueError("高级规则的 id.source 须与表单选中的主键输入列一致")
        if not isinstance(draft.get("derived", []), list):
            raise ValueError("derived 需要填写派生字段列表")
        draft.setdefault("derived", []).extend(
            {"builtin": name, "source": derived_column.value, "path": path.value.split(".")}
            for name, (enabled, path) in builtin_fields.items() if enabled.value
        )
        if mongo and submission_index.value and isinstance(draft["indexes"], list) and not any(
            isinstance(index, dict) and index.get("keys") == [["submission_id", 1]] for index in draft["indexes"]
        ):
            draft["indexes"].append({"name": "submission_id_1", "keys": [["submission_id", 1]]})
        fields = []
        for original, choose, path, kind, nullable, places, desc in state["fields"]:
            field = {"source": original["source"], "write": choose.value, "path": path.value.split("."),
                     "type": kind.value, "nullable": nullable.value}
            if desc.value or "description" in original:
                field["description"] = desc.value
            if kind.value == "float64" and places.value is not None and choose.value:
                field["truncate_places"] = places.value
            fields.append(field)
        draft["fields"] = fields
        return draft, overrides

    def prepare(path):
        observation = state["observation"]
        if observation is None or str(path) != observation["path"]:
            raise ValueError("先载入当前 Probe 报告")
        name = reviewer.value.strip()
        if not name or not metadata_db.value.strip():
            raise ValueError("填写审核人和元数据位置")
        mongo = backend.value == "mongodb"
        duckdb = backend.value == "duckdb"
        connection_value = database_file.value.strip() if duckdb else uri.value.strip()
        if not connection_value:
            raise ValueError("填写 DuckDB 文件" if duckdb else f"填写{uri.description}")
        draft, overrides = build_rules()
        script = python_file.value.strip() or None
        work = _task_workspace(path)
        pending = state["pending"]
        if pending is not None:
            approved, run, original_choices = pending
            saved = review.read_confirmed(approved)
            if ((draft, name, overrides, script) != original_choices
                    or path.read_bytes().decode("utf-8") != saved["report_raw"]
                    or script and (saved["python"] or {}).get("source") != Path(script).expanduser().read_text(encoding="utf-8")):
                raise ValueError("已有冻结的方案。修改方案后请重新载入报告并准备新任务")
        else:
            while True:
                task_name = _next_task_name(work, observation["report"]["dataset_id"])
                approved = work / f"{task_name}.confirmed.json"
                run = work / task_name
                try:
                    review.confirm(path, draft, name, approved, overrides=overrides, python_file=script,
                                   expected_report=observation["raw"], based_on=state["based_on"])
                except FileExistsError:
                    if approved.is_file():
                        continue
                    raise
                break
            state["pending"] = (approved, run, (draft, name, overrides, script))
        if mongo:
            connection = {"target_uri": connection_value, "metadata_database": metadata_db.value.strip()}
        else:
            key = "duckdb_path" if duckdb else "postgres_dsn"
            connection = {key: connection_value, "metadata_schema": metadata_db.value.strip()}
        if not duckdb:
            uri.value = ""
        settings = dict(state["settings"])
        if state["original_backend"] != backend.value:
            for option in ("batch_rows", "batch_bytes", "load_workers", "write_concern", "postgres_write_mode"):
                settings.pop(option, None)
        if backend.value == "postgresql":
            settings.update(postgres_write_mode=pg_write_mode.value, batch_rows=pg_batch_rows.value)
        settings.update(max_rejected=rejected_limit.value, quarantine_write_errors=quarantine_writes.value,
                        adaptive_tuning=adaptive.value)
        try:
            ingest.prepare(approved, connection, run, settings=settings)
        except Exception as error:
            message = str(error).replace(connection_value, "<private connection string>") if not duckdb else str(error)
            raise ValueError(message) from None
        state["pending"] = None
        return run, draft["target"]

    for button, callback in ((add_object, add_group), (select_visible, lambda: set_selection(True)),
                             (clear_selection, lambda: set_selection(False)), (fold, lambda: edit_selected("fold")),
                             (write_selected, lambda: edit_selected("write")), (skip_selected, lambda: edit_selected("skip"))):
        action(button, callback)
    column_filter.observe(filter_columns, names="value")
    evidence_column.observe(show_evidence, names="value")
    id_mode.observe(lambda change: setattr(id_column, "disabled", change["new"] in {"python", "generated"}), names="value")
    backend.observe(show_targets, names="value")
    show_targets()
    editor = widgets.VBox([
        widgets.HBox([backend, namespace, table]), uri, database_file, pg_options,
        widgets.HBox([metadata_db, reviewer, id_type]),
        widgets.HBox([id_mode, id_column, submission_index]),
        widgets.HTML("可空初值来自 Probe 确认的空值。字段描述可在此编辑或清空，确认后随方案写入元数据库。"
                     "自动生成 UUID 时，新任务重导同一批源数据会生成新主键。"),
        widgets.HBox([evidence_column]), evidence_view,
        widgets.Box([fields_view], layout=widgets.Layout(overflow="auto", max_height="420px")),
        widgets.Accordion(children=[widgets.VBox([
            widgets.HBox([new_object, add_object]),
            widgets.HBox([group, fold]),
            widgets.HBox([column_filter, select_visible, clear_selection]),
            column_selection, selection_info,
            widgets.HBox([write_selected, skip_selected]),
        ])], titles=["批量折叠和写入选择"], selected_index=None),
        widgets.Accordion(children=[widgets.VBox([derived_column, *[widgets.HBox(pair) for pair in builtin_fields.values()]])],
                          titles=["分子派生字段"], selected_index=None),
        advanced_box, invalid_policy, quarantine_writes, rejected_limit, adaptive, approve,
    ], layout=widgets.Layout(display="none"))
    return editor, load, prepare


def show_ingestion():
    import ipywidgets as widgets
    from IPython.display import FileLink, HTML

    project = Path(__file__).resolve().parents[1]
    wide = widgets.Layout(width="100%")
    style = {"description_width": "initial"}
    state = {"run": None, "run_report": None, "destination": "", "worker": None}
    report = widgets.Text(description="Probe 报告", placeholder="填写 probe_report.json 的路径", layout=wide,
                          style=style, continuous_update=False)
    task = widgets.Dropdown(description="已有任务", options=[("请选择", None)], style=style)
    load = widgets.Button(description="载入报告", button_style="primary")
    reopen = widgets.Button(description="打开已有任务")
    clone = widgets.Button(description="基于选中任务新建")
    report_info = widgets.HTML()
    run_location = widgets.HTML()
    approve = widgets.Button(description="确认并准备任务", button_style="primary")
    check = widgets.Button(description="检查目标")
    apply_indexes = widgets.Button(description="应用批准的索引")
    ddl = widgets.Button(description="查看业务建表 SQL")
    preview = widgets.Button(description="预览转换结果")
    preview_count = widgets.IntSlider(value=3, min=1, max=3, description="预览条数", style=style,
                                      layout=widgets.Layout(width="190px"))
    limit = widgets.BoundedIntText(description="本次最多处理行数", value=1000, min=1, max=2**31 - 1, style=style)
    everything = widgets.Checkbox(description="读完剩余数据", indent=False)
    start = widgets.Button(description="运行 / 续跑", button_style="primary")
    result = widgets.Button(description="查看结果")
    export = widgets.Button(description="重建结果文件")
    status = widgets.HTML()
    output = widgets.Output()
    log = widgets.Textarea(disabled=True, layout=widgets.Layout(width="100%", height="155px"))
    buttons = (load, reopen, clone, approve, check, apply_indexes, ddl, preview, start, result, export)

    def notify(message, *, error=False):
        status.value = f"<{'strong' if error else 'span'}>{escape(str(message))}</{'strong' if error else 'span'}>"

    def action(button, callback):
        def click(_):
            try:
                callback()
            except Exception as error:
                notify(error, error=True)
        button.on_click(click)

    def report_path():
        if not report.value.strip():
            raise ValueError("填写 Probe 报告路径")
        return Path(report.value.strip()).expanduser().resolve()

    def refresh_tasks(_=None):
        try:
            path = report_path()
            work = _task_workspace(path)
            names = sorted(
                (entry.name for entry in work.iterdir() if (entry / "run.json").is_file()), reverse=True,
            ) if work.is_dir() else []
        except (ValueError, OSError, RuntimeError):
            task.options = [("请选择", None)]
            run_location.value = ""
            return
        selected = task.value
        task.options = [("请选择", None), *[(name, name) for name in names]]
        task.value = selected if selected in names else None
        if state["run_report"] == path and state["run"] is not None:
            run_location.value = (f"已批准写入 <b>{escape(state['destination'])}</b> · 当前任务 "
                                  f"<code>{escape(str(state['run']))}</code>")
        else:
            run_location.value = f"任务工作区&nbsp; <code>{escape(str(work))}</code> · 确认时自动命名"

    def active_run():
        if state["run"] is None or state["run_report"] != report_path() or task.value != state["run"].name:
            raise ValueError("请先打开下拉框中选中的任务，或载入报告准备新任务")
        return state["run"]

    editor, load_fields, prepare_draft = _approval_form(widgets, approve, action)

    def load_report(based_on=None):
        path = report_path()
        observation = review.open_report(path)
        if based_on is None:
            load_fields(observation)
        else:
            inherited = review.read_confirmed(based_on)
            previous_run = based_on.parent
            settings = json.loads((previous_run / "run.json").read_text(encoding="utf-8"))["settings"]
            previous_endpoint = json.loads((previous_run / "connections.json").read_text(encoding="utf-8"))
            metadata_name = previous_endpoint.get("metadata_database", previous_endpoint.get("metadata_schema", "metadata"))
            load_fields(observation, based_on=based_on, inherited=inherited, settings=settings, metadata_name=metadata_name)
        state.update(run=None, run_report=None, destination="")
        editor.layout.display = ""
        output.outputs = ()
        log.value = ""
        everything.value = False
        limit.value = 1000
        report_data = observation["report"]
        source_format = report_data["scan"].get("source_format", "csv").upper()
        described = sum("description" in field for field in observation["draft"]["fields"])
        report_info.value = escape(f'{report_data["dataset_id"]} · {source_format} · {report_data["scan"]["mode"].upper()} · '
                                   f'{len(report_data["columns"])} 列 · Probe 提供 {described} 个字段描述')
        refresh_tasks()
        if based_on is None:
            notify("报告已载入。各列默认写入，请核对类型和目标。")
        else:
            notify(f"已从 {based_on.parent.name} 载入规则。填写本次连接和审核人后会准备新任务。")

    def clone_task():
        if task.value is None:
            raise ValueError("请先从下拉框选择要复用的已有任务")
        load_report(_task_workspace(report_path()) / task.value / "confirmed.json")

    def open_approved(run, target):
        # The displayed destination and all execution buttons refer to the same frozen task.
        relational = target.get("backend", "mongodb") != "mongodb"
        destination = ".".join((target["schema"], target["table"]) if relational else
                               (target["database"], target["collection"]))
        state.update(run=run, run_report=report_path(), destination=destination)
        editor.layout.display = "none"
        ddl.layout.display = "" if relational else "none"
        apply_indexes.layout.display = "none" if relational else ""
        refresh_tasks()
        task.value = run.name

    def confirm_and_prepare():
        path = report_path()
        if state["run_report"] == path and state["run"] is not None:
            raise ValueError("当前已有任务。准备新任务请先重新载入报告")
        run, target = prepare_draft(path)
        open_approved(run, target)
        notify(f"任务已准备。目录 {run}")

    def render_result(summary=None):
        run = active_run()
        if summary is None:
            summary = ingest.result(run)
        counts = summary["totals"]
        destination = state["destination"]
        status_text = {"prepared": "已准备", "paused_limit": "达到本次行数，已暂停", "stopped_error": "遇错停止", "retry_wait": "等待自动重连",
                       "completed": "已处理完毕", "completed_with_rejections": "已处理完毕，含隔离行"}
        rows = [("目标", destination), ("状态", f"{status_text.get(summary['status'], '')} ({summary['status']})"),
                ("报告源行数", summary["expected_records"]), ("已提取源行", summary["rows_extracted"]),
                ("已结算源行", counts["read"]), ("未提取源行", summary["unread_records"]),
                ("本次确认已入库", summary["confirmed_written"]), ("待修正补写", summary["awaiting_repair"]),
                ("已确认新增", counts["inserted"]), ("跳过", counts["skipped"]), ("隔离", counts["rejected"]),
                ("恢复时已在目标", counts["recovered_existing"]), ("未决", summary["unresolved_records"])]
        output.outputs = ()
        output.append_display_data(HTML("<table>" + "".join(
            f"<tr><th>{label}</th><td>{escape(str(value))}</td></tr>" for label, value in rows) + "</table>"))
        if profile := summary.get("tuning"):
            limits = profile["limits"]
            note = (f"下一包上限 {limits['package_rows']:,} 行 · 每批 {limits['batch_rows']:,} 行 · "
                    f"转换并发 {limits['convert_workers']}\n")
            if sample := profile.get("last_sample"):
                labels = {"read": "源读取", "convert_wait": "等待转换", "sink_write": "目标写入",
                          "local_receipts": "本地回执", "staging": "暂存及其他开销", "mixed": "多阶段接近"}
                note += (f"最近可比较数据包 · {labels[sample['bottleneck']]} · {sample['rows_per_second']:,.0f} 行/秒\n")
            output.append_stdout(note)
        if timings := summary.get("load_io"):
            labels = {
                "prewrite_lookup": "写前查询主键", "mongo_insert_confirm": "插入并等待 MongoDB 确认",
                "mongo_duplicate_lookup": "核对重复主键", "mongo_recovery_lookup": "核实未确认写入",
                "postgres_insert_confirm": "PostgreSQL 写入与提交",
                "postgres_copy_to_stage": "PostgreSQL COPY 到暂存表",
                "postgres_merge": "PostgreSQL 合并到业务表",
                "postgres_values_insert": "PostgreSQL 多行 INSERT",
                "postgres_isolate": "PostgreSQL 拆批隔离",
                "local_ownership_lookup": "读取本地恢复记录", "local_ownership_write": "保存恢复用主键",
                "local_pending_receipt": "保存写入前回执", "local_final_receipt": "保存最终回执",
            }
            lines = [f"{label}  {timings[key]['calls']:,} 次  {timings[key]['worker_seconds']:,.2f} 秒"
                     for key, label in labels.items() if key in timings]
            if "mongo_insert_confirm" in timings and "prewrite_lookup" not in timings:
                lines.insert(0, "写前查询主键  0 次")
            output.append_stdout("装载计时（各并行操作耗时相加）\n" + "\n".join(lines) + "\n")
        if summary["last_error"]:
            output.append_stdout(summary["last_error"]["message"] + "\n")
        if cleanup_error := summary.get("ownership_cleanup_error"):
            output.append_stdout("已完成入库，恢复暂存清理失败：" + cleanup_error + "\n")
        written = summary["written_examples"]
        if written:
            output.append_stdout("从目标库读回的本任务写入样例\n" + json.dumps(written, indent=2, ensure_ascii=False) + "\n")
        elif summary["status"] in {"completed", "completed_with_rejections", "paused_limit"}:
            output.append_stdout("本任务没有可展示的已写入样例\n")
        if summary["written_examples_error"]:
            output.append_stdout(summary["written_examples_error"] + "\n")
        if summary["source_error"]:
            output.append_stdout(json.dumps(summary["source_error"], indent=2, ensure_ascii=False) + "\n")
        sample = summary["events"]
        if sample:
            output.append_stdout("事件数量\n" + json.dumps(summary["event_counts"], ensure_ascii=False) +
                                 "\n分组样例\n" + json.dumps(sample, indent=2, ensure_ascii=False))
        report_path = run / "run_report.json"
        if report_path.is_file():
            output.append_display_data(FileLink(report_path))

    def reopen_task():
        path = report_path()
        if task.value is None:
            raise ValueError("请先从下拉框选择已有任务")
        run = _task_workspace(path) / task.value
        summary = ingest.result(run)
        if summary["probe_report_path"] != str(path):
            saved = review.read_confirmed(run / "confirmed.json")
            if not review.same_observation(json.loads(saved["report_raw"]), review.open_report(path)["report"]):
                raise ValueError("选中的任务和当前报告的探查内容不一致")
        open_approved(run, summary["schema"]["target"])
        report_info.value = ""
        log.value = ""
        everything.value = False
        limit.value = 1000
        render_result(summary)
        notify(f"已打开 {run}")

    def display_ddl():
        approved = review.read_confirmed(active_run() / "confirmed.json")
        output.outputs = ()
        output.append_stdout(ingest.business_ddl(approved["rules"]))

    def check_target():
        target = ingest.check(active_run())
        output.outputs = ()
        output.append_stdout(json.dumps(target, ensure_ascii=False, indent=2, default=str))
        notify("依赖缺失，请查看检查结果" if target["missing"] else "目标检查通过", error=bool(target["missing"]))

    def preview_conversion():
        from bson.json_util import dumps

        samples = ingest.preview(active_run(), limit=preview_count.value)
        output.outputs = ()
        output.append_stdout(dumps(samples, indent=2, ensure_ascii=False) + "\n")
        notify("已预览源行转换。自动生成的 UUID 在正式运行时重新生成。")

    def apply():
        summary = ingest.indexes(active_run(), apply=True)
        output.outputs = ()
        output.append_stdout(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
        notify("已应用批准的索引")

    async def run_task(command):
        progress = deque(maxlen=35)
        try:
            process = await asyncio.create_subprocess_exec(*command, cwd=project, stdout=asyncio.subprocess.DEVNULL,
                                                           stderr=asyncio.subprocess.PIPE, limit=256 * 1024)
            async for line in process.stderr:
                progress.append(line.decode("utf-8", errors="replace").rstrip()[:2000])
                log.value = "\n".join(progress)
            code = await process.wait()
            render_result()
            notify("运行失败，详见进度和结果" if code not in {0, 2} else "本次运行结束", error=code not in {0, 2})
        except Exception as error:
            notify(error, error=True)
        finally:
            state["worker"] = None
            for widget in (*buttons, report, task):
                widget.disabled = False

    def start_run():
        if state["worker"] is not None:
            return
        run = active_run()
        log.value = ""
        command = [sys.executable, "-B", "-m", "data_ingestion", "run", str(run)]
        if not everything.value:
            command.extend(["--max-records", str(limit.value)])
        for widget in (*buttons, report, task):
            widget.disabled = True
        notify("运行中")
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            asyncio.run(run_task(command))
        else:
            state["worker"] = loop.create_task(run_task(command))

    def rebuild_report():
        path = ingest.export(active_run())
        render_result()
        notify(f"结果文件已更新：{path}")

    for button, callback in ((load, load_report), (reopen, reopen_task), (clone, clone_task), (approve, confirm_and_prepare),
                             (check, check_target), (preview, preview_conversion), (apply_indexes, apply),
                             (ddl, display_ddl), (start, start_run),
                             (result, render_result), (export, rebuild_report)):
        action(button, callback)
    report.observe(refresh_tasks, names="value")
    everything.observe(lambda change: setattr(limit, "disabled", change["new"]), names="value")
    ddl.layout.display = "none"
    return widgets.VBox([
        report, load, report_info, widgets.HBox([task, reopen, clone]), run_location, editor,
        widgets.HBox([check, preview, preview_count, apply_indexes, ddl]),
        widgets.HBox([limit, everything, start, result, export]), status, log, output,
    ])
