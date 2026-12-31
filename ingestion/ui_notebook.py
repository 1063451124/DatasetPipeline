"""Draft editor and run control UI. Only the service inspects sources, validates rules, or manages runs."""

import asyncio
import json
from dataclasses import replace
from html import escape
from pathlib import Path
from uuid import uuid4
from weakref import WeakKeyDictionary, ref

from .models import BULK_PACKAGE_ROWS, DEFAULT_PACKAGE_ROWS, Connection, SourcePos, Status, Target, sanitize_text
from .review import PathConflictError, format_path_conflict
from .ui_fields import FieldGrid
from .ui_rules import RuleControls

_mounted = WeakKeyDictionary()
_ACTIVE = (Status.RUNNING, Status.RETRY_WAIT)


def _text(value):
    return json.dumps(value, ensure_ascii=False, default=str, indent=2)


def _pre(value):
    return "<pre>" + escape(str(value)) + "</pre>"


def _error_status(error, secret=None):
    if isinstance(error, PathConflictError):
        return _pre(sanitize_text(format_path_conflict(error.conflict), (secret,) if secret else ()))
    return f"操作失败（{escape(type(error).__name__)}），请检查输入与连接"


def _cell(value):
    return "—" if value is None else escape(str(value))


class _Panel:
    def __init__(self, service, probe_result, connection, *, jupyter_root=None, poll_interval=5.0):
        import ipywidgets as w

        self.service = service
        self.jupyter_root = Path(jupyter_root).expanduser().resolve() if jupyter_root is not None else None
        self.poll_interval = float(poll_interval)
        self.draft = self.review = self.plan = None
        self.revision = self.request = 0
        self.active = True
        self.listeners = []
        self.muting = False
        self.approval_id = self.create_id = None
        self._poll_task = None
        self._start_token = None
        self._last_reconciliation = None

        def button(label, callback):
            widget = w.Button(description=label)

            def guarded(b):
                if not self.active or b.disabled:
                    return
                try:
                    callback(b)
                except Exception as exc:
                    self.status.value = (
                        f"操作失败（{escape(type(exc).__name__)}），请核对输入并应用字段和存法修改"
                    )

            widget.on_click(guarded)
            self.listeners.append((widget, guarded, True))
            return widget

        def text(label, value=""):
            return w.Text(description=label, value=value, style={"description_width": "initial"})

        self.input = text(
            "报告路径",
            str(probe_result or "")
            if not isinstance(probe_result, dict)
            else str(probe_result["report_path"]),
        )
        self.observation = text("观测 ID")
        self.overrides = text("分片覆盖", "{}")
        self.parent_plan = text("派生自 Plan")
        self.backend = w.Dropdown(description="目标", options=["mongodb", "postgresql"])
        self.database = text("库")
        self.schema = text("Schema", "public")
        self.name = text("表 / 集合")
        self.connection_mode = w.ToggleButtons(
            options=[("直接连接", "direct"), ("配置别名", "alias")],
            value=connection.mode if connection else "direct",
        )
        self.secret = text("URI / DSN / 别名", connection.value if connection else "")
        self.rules = RuleControls(w, self._listen, self._invalidate)
        self.key = self.rules.key
        self.grid = FieldGrid(w, service.field_types(), self._row_edit, self._toggle_row)
        self.quarantine = w.Checkbox(description="隔离可定位的单条写入错误", value=True)
        self.conflicts = w.Checkbox(description="检查同键异值", value=True)
        self.invalid = w.Dropdown(options=["quarantine", "stop"], description="行错误")
        self.reject_limit = text("累计拒收上限")
        self.notice = w.HTML()
        self.summary = w.HTML()
        self.status = w.HTML()
        self.run_status = w.HTML()
        self.output = w.HTML()
        self.search = text("筛选字段")
        self.filter = w.Dropdown(options=["全部", "候选待审", "有风险"])
        self.selection = w.SelectMultiple(rows=7, layout=w.Layout(width="95%"))
        self.parent = text("父对象", "")
        self.parent.placeholder = '留空回顶层；多层用 ["a","b"]'
        self.storage = w.ToggleButtons(
            options=[("保留完整结构", "preserve"), ("每项存成文本", "item_json_text")]
        )
        self.editor = w.Textarea(description="字段规则", layout=w.Layout(width="95%", height="150px"))
        self.derived = w.Textarea(description="衍生", value="[]")
        self.functions = w.Textarea(description="受信源码")
        self.indexes = text("索引", "[]")
        self.tokens = text("空值", "[]")
        self.limit = w.BoundedIntText(value=3, min=1, max=1000, description="预览数")
        self.positions = text("位置数组", "")
        self.reviewer = text("审批人")
        self.run_id = text("Run ID")
        self.max_records = text("本次限额", "1000")
        self.probe = probe_result
        self.load = button("载入来源", self._load)
        self.validate = button("校验 Schema", self._validate)
        self.preview = button("预览草案", self._preview)
        self.check = button("检查目标", self._check)
        self.approve = button("批准计划", self._approve)
        self.create = button("创建运行", self._create)
        self.reopen = button("重开运行预览", self._reopen)
        self.start = button("启动 / 继续", self._start)
        self.pause = button("请求暂停", self._pause)
        self.attach = button("挂接 / 刷新运行", self._attach)
        self.read_target = button("目标实读样例", self._read_examples)
        self.outcome_kind = w.Dropdown(
            options=[
                ("拒收 (rejected)", "rejected"),
                ("跳过 (skipped)", "skipped"),
                ("待处理 (outstanding)", "outstanding"),
            ],
            value="rejected",
            description="结果类别",
        )
        self.outcome_stage = w.Dropdown(
            options=[
                ("全部", ""),
                ("transform", "transform"),
                ("write", "write"),
                ("conflict", "conflict"),
            ],
            value="",
            description="阶段筛选",
        )
        self.outcome_page = w.BoundedIntText(value=0, min=0, max=1_000_000, description="页码")
        self.outcome_limit = w.BoundedIntText(value=20, min=1, max=200, description="每页条数")
        self.browse_outcomes = button("浏览结果", self._browse_outcomes)
        self.outcome_list = w.SelectMultiple(rows=6, layout=w.Layout(width="95%"))
        self.verify_skipped = w.Checkbox(description="核查全部跳过项", value=False)
        self.applied_runs = text("已应用补写 Run IDs", "")
        self.do_reconcile = button("对账核减", self._reconcile)
        self.reconcile_output = w.HTML()
        self.repair_kind = w.Dropdown(
            options=[
                ("待处理 (outstanding)", "outstanding"),
                ("已拒收 (rejected)", "rejected"),
                ("已跳过 (skipped)", "skipped"),
                ("仅选中位置", "selected"),
            ],
            value="outstanding",
            description="补写范围",
        )
        self.repair_plan_id = text("补写 Plan ID (可空)", "")
        self.create_repair = button("创建补写运行", self._create_repair)
        self.export_kind = w.Dropdown(
            options=[
                ("运行结果 JSON", "result"),
                ("rejected Parquet", "rejected"),
                ("skipped Parquet", "skipped"),
                ("outstanding Parquet", "outstanding"),
            ],
            value="result",
            description="导出类型",
        )
        self.export_path = text("导出路径", "")
        self.export_btn = button("导出", self._export)
        self.save = button("应用字段规则", lambda _: self._edit(json.loads(self.editor.value), single=True))
        self.move = button("移入父对象", lambda _: self._edit({}, move=True))
        self.skip = button("跳过", lambda _: self._edit({"write": False}))
        self.write = button("写入", lambda _: self._edit({"write": True}))
        self.apply_storage = button("应用存法", lambda _: self._edit({"storage": self.storage.value}))
        self.select_visible = button(
            "勾选筛选结果", lambda _: setattr(self.selection, "value", self.grid.visible)
        )
        self.clear = button("清空勾选", lambda _: setattr(self.selection, "value", ()))
        self.infer_nulls = button("按探查设置可空", self._infer_nulls)
        self.package_rows = w.Dropdown(
            description="新运行结算",
            options=[("标准 · 4,096 行", DEFAULT_PACKAGE_ROWS), ("全量 · 16,384 行", BULK_PACKAGE_ROWS)],
            style={"description_width": "initial"},
        )
        self.all_records = w.Checkbox(description="读完剩余数据", indent=False)
        self._listen(self.all_records, lambda e: setattr(self.max_records, "disabled", e.new))
        self.recent = w.Dropdown(description="已有运行", layout=w.Layout(width="85%"))
        self.history = button("刷新运行列表", self._history)
        self._listen(self.recent, self._choose_run)
        self._listen(self.backend, self._target_view)
        self._target_view()
        self.clone = button("从运行派生草案", self._clone)
        self.box = self._layout(w)
        self.box.panel = self
        for ctrl in (self.input, self.observation, self.overrides, self.parent_plan):
            self._listen(ctrl, self._source_changed)
        for ctrl in (
            self.backend,
            self.database,
            self.schema,
            self.name,
            self.connection_mode,
            self.secret,
            self.key,
            self.conflicts,
            self.quarantine,
            self.invalid,
            self.derived,
            self.functions,
            self.tokens,
            self.indexes,
            self.reviewer,
            self.editor,
            self.parent,
        ):
            self._listen(ctrl, self._invalidate)
        for ctrl in (self.search, self.filter):
            self._listen(ctrl, self._refresh)
        self._listen(self.selection, self._select)
        self._listen(self.storage, self._invalidate)
        for ctrl in (self.run_id, self.limit, self.positions):
            self._listen(ctrl, self._cancel)
        self._invalidate()

    def _layout(self, w):
        def fold(title, *items):
            box = w.Accordion(children=[w.VBox(items)], selected_index=None)
            box.set_title(0, title)
            return box

        def line(items):
            return w.Box(items, layout=w.Layout(display="flex", flex_flow="row wrap", align_items="center"))

        self.input.layout.width = self.secret.layout.width = "95%"
        self.load.button_style = self.check.button_style = "primary"
        self.approve.button_style = "success"
        return w.VBox(
            [
                w.HTML(
                    "<h3>1 · 来源与目标</h3>回填说明后请选择 reviewed/probe_report.json，清空观测 ID。"
                    "同时填写时优先按观测 ID 读取台账原件。"
                ),
                self.input,
                line([self.observation, self.parent_plan, self.load]),
                fold("分片路径覆盖", self.overrides),
                self.summary,
                line([self.backend, self.database, self.schema, self.name]),
                self.connection_mode,
                self.secret,
                self.rules.primary,
                w.HTML(
                    "<h3>2 · 确认字段</h3>直接修改表格，离开输入框后更新草案。删除说明即清空，选继承可恢复探查说明。"
                    "字段名中的点号按原文保留。"
                ),
                line([self.search, self.filter, self.grid.count]),
                self.grid.table,
                line([self.select_visible, self.clear, self.write, self.skip, self.infer_nulls]),
                line([self.parent, self.move, self.storage, self.apply_storage]),
                w.HTML("批量操作仅作用于勾选项。「按探查设置可空」仅将有确认空值的勾选列设为可空。"),
                fold("查看探查证据", self.grid.evidence, self.grid.detail),
                fold("分子派生字段", self.rules.molecular),
                fold(
                    "高级规则 · 仅需自定义时展开",
                    w.HTML(
                        "选中一行修改字段 JSON 后请点「应用字段规则」。Python 主键在下方主键规则中配置 function 和 inputs。"
                    ),
                    self.selection,
                    self.editor,
                    self.save,
                    self.key,
                    self.derived,
                    self.functions,
                    self.indexes,
                    self.tokens,
                ),
                line([self.conflicts, self.invalid, self.quarantine, self.reject_limit]),
                self.notice,
                w.HTML(
                    "<h3>3 · 预览与审批</h3>填好审批人再检查目标。批准计划会冻结整个 Schema，启动运行后才写入目标。"
                ),
                line([self.limit, self.positions, self.validate, self.preview]),
                line([self.reviewer, self.check, self.approve]),
                self.status,
                self.output,
                w.HTML("<h3>4 · 运行与续跑</h3>"),
                line([self.package_rows, self.create]),
                w.HTML(
                    "大包减少台账提交，增加内存、暂停等待和故障重核范围。"
                    "MongoDB 每次最多发送 4,096 行，PostgreSQL 每个结算包一个事务。"
                    "仅创建时生效，续跑沿用原配置。"
                ),
                line([self.run_id, self.reopen, self.attach]),
                fold("打开已有运行或派生新草案", self.recent, line([self.history, self.clone])),
                line([self.max_records, self.all_records, self.start, self.pause, self.read_target]),
                self.run_status,
                fold(
                    "结果、补写与对账",
                    line(
                        [
                            self.outcome_kind,
                            self.outcome_stage,
                            self.outcome_page,
                            self.outcome_limit,
                            self.browse_outcomes,
                        ]
                    ),
                    self.outcome_list,
                    line([self.verify_skipped, self.applied_runs, self.do_reconcile]),
                    self.reconcile_output,
                    line([self.repair_kind, self.repair_plan_id, self.create_repair]),
                    line([self.export_kind, self.export_path, self.export_btn]),
                ),
            ]
        )

    def _target_view(self, *_):
        pg = self.backend.value == "postgresql"
        self.schema.layout.display = "" if pg else "none"
        self.name.description = "表" if pg else "集合"

    def _history(self, b):
        def show(page):
            self.recent.options = [
                ("选择最近的运行", None),
                *((f"{r.status.value} · {r.run_id} · 已读 {r.read}", r.run_id) for r in page.items),
            ]

        self._dispatch(b, lambda: self.service.list_runs(limit=100), show)

    def _choose_run(self, event):
        if event.new:
            self.run_id.value = event.new

    def _clone(self, b):
        rid = self.run_id.value.strip()

        def work():
            return self.service.get_plan(self.service.get_run(rid).plan_id)

        def open_parent(plan):
            tid = plan.payload["target_identity"]
            self.backend.value = tid["backend"]
            self.database.value = tid["database"]
            self.schema.value = tid.get("schema") or "public"
            self.name.value = tid["name"]
            self.input.value = ""
            self.observation.value = plan.observation_id
            self.parent_plan.value = plan.plan_id
            self._load(self.load)

        self._dispatch(b, work, open_parent)

    def _listen(self, w, fn):
        w.observe(fn, names="value")
        self.listeners.append((w, fn, False))

    def detach(self):
        self.active = False
        self.grid.detach()
        self._stop_polling()
        for w, fn, is_button in self.listeners:
            if is_button:
                w.on_click(fn, remove=True)
            else:
                w.unobserve(fn, names="value")
        self.listeners.clear()

    def _stop_polling(self):
        if self._poll_task is not None and not self._poll_task.done():
            self._poll_task.cancel()
        self._poll_task = None

    def _ensure_polling(self, run_id):
        if not self.active:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._stop_polling()
        self._poll_task = loop.create_task(self._poll_loop(run_id))

    async def _poll_loop(self, run_id):
        try:
            while self.active and self.run_id.value.strip() == run_id:
                await asyncio.sleep(self.poll_interval)
                if not self.active or self.run_id.value.strip() != run_id:
                    break
                summary = await asyncio.to_thread(self.service.get_run, run_id)
                if not self.active or self.run_id.value.strip() != run_id:
                    break
                self._render_run(summary)
                if summary.status not in _ACTIVE:
                    break
        except asyncio.CancelledError:
            return
        except Exception:
            return

    def _cancel(self, *_):
        if self.muting:
            return
        self.request += 1
        self.output.value = ""

    def _source_changed(self, *_):
        self.draft = None
        self.grid.load(None)
        self.summary.value = ""
        self._refresh()
        self._invalidate()

    def _invalidate(self, *_):
        if self.muting:
            return
        self._cancel()
        self.revision += 1
        self.review = self.plan = self.approval_id = self.create_id = None
        self.approve.disabled = self.create.disabled = True
        self.status.value = ""
        policy = "" if self.conflicts.value else "重复键将跳过，不自动比较其他字段"
        self.notice.value = "；".join(x for x in (policy, self._collision_notice()) if x)

    def _collision_notice(self):
        if not self.draft:
            return ""
        try:
            derived = self.rules.derived(json.loads(self.derived.value))
        except (ValueError, TypeError):
            return ""
        conflicts = self.service.diagnose_paths(
            self.draft.fields, derived, pg=self.backend.value != "mongodb"
        )
        return "；".join(
            escape(sanitize_text(conflict.message, (self.secret.value,))) for conflict in conflicts
        )

    def _target(self):
        if self.backend.value == "mongodb":
            return Target.mongo(self.database.value, self.name.value)
        return Target.postgres(self.database.value, self.schema.value, self.name.value)

    def _connection(self):
        return Connection(self.connection_mode.value, self.secret.value)

    def _require_connection(self):
        if self.connection_mode.value == "direct" and not self.secret.value.strip():
            self.status.value = "请重新输入目标连接串"
            return None
        return self._connection()

    def _parse_budget(self):
        if self.all_records.value:
            return None
        raw = self.max_records.value.strip()
        if not raw or raw.lower() in ("none", "all") or raw == "全部":
            return None
        value = int(raw)
        if value < 1:
            raise ValueError("限额必须为正整数")
        return value

    def _render_run(self, summary):
        stages = dict(getattr(summary, "stage_ns", ()))
        labels = (("read", "源读取"), ("transform", "转换"), ("prepare", "编码准备"),
                  ("write", "目标写入与核对"), ("control", "台账写入"))
        timings = " · ".join(
            f"{label} {stages[key] / 1e9:.3f}s" for key, label in labels if key in stages
        )
        timing_line = (
            f"<div>累计耗时（含重试，台账计至上次提交） · {timings}</div>" if timings else ""
        )
        parent_line = (
            f"<div><b>parent_run_id</b>: {escape(summary.parent_run_id)} (补写运行)</div>"
            if summary.parent_run_id
            else ""
        )
        budget_line = ""
        if summary.reason_code == "PENDING_BUDGET":
            budget_line = (
                f"<div>上次未决范围仍需补写。本次未写入，请将额度设为至少 {summary.pending_rows} 条"
                "或选择读完剩余数据后继续。</div>"
            )
        self.run_status.value = (
            "<div style='border:1px solid #ccc;padding:8px;'>"
            f"<div><b>run_id</b>: {escape(summary.run_id)} · <b>revision</b>: {summary.revision}</div>"
            f"{parent_line}"
            f"<div><b>status</b>: {escape(summary.status.value)} · "
            f"<b>reason_code</b>: {escape(str(summary.reason_code))} · "
            f"<b>phase</b>: {escape(summary.phase)}</div>"
            f"{budget_line}{timing_line}"
            f"<div><b>read</b>: {summary.read}（已结算） · <b>inserted</b>: {summary.inserted} · "
            f"<b>skipped</b>: {summary.skipped} · <b>rejected</b>: {summary.rejected}</div>"
            f"<div><b>未结算 (unsettled)</b>: {summary.unsettled} · "
            f"<b>待处理质量问题 (outstanding)</b>: {summary.outstanding} · "
            f"<b>未核对跳过 (unchecked_skipped)</b>: {summary.unchecked_skipped}</div>"
            f"<div><b>budget</b>: {escape(str(summary.budget))} · "
            f"<b>retry_at</b>: {escape(str(summary.retry_at))}</div>"
            "</div>"
        )

    def _dispatch(self, button, work, accept, *, invalidate_on_edit=True):
        """The revision invalidates edits. Request order also guards repeated reads."""
        self.request += 1
        token = (self.revision if invalidate_on_edit else -1), self.request
        button.disabled = True
        self.status.value = "处理中"
        self.output.value = ""

        def current():
            rev = self.revision if invalidate_on_edit else -1
            return self.active and token == (rev, self.request)

        def finish(value=None, error=None):
            try:
                if current():
                    if error:
                        self.status.value = _error_status(error, self.secret.value)
                    else:
                        self.status.value = ""
                        accept(value)
            finally:
                button.disabled = False

        async def run():
            try:
                value = await asyncio.to_thread(work)
            except Exception as exc:
                finish(error=exc)
            else:
                finish(value)

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            try:
                value = work()
            except Exception as exc:
                finish(error=exc)
            else:
                finish(value)
        else:
            loop.create_task(run())

    def _load(self, button):
        self._source_changed()
        obs, report, parent, target = (
            self.observation.value,
            self.input.value,
            self.parent_plan.value,
            self._target(),
        )
        overrides = self.overrides.value
        if isinstance(self.probe, dict) and str(self.probe["report_path"]) == report:
            report = self.probe

        def load():
            if obs:
                data = self.service.inspect_observation(obs, overrides=json.loads(overrides))
            else:
                data = self.service.inspect_probe(report, overrides=json.loads(overrides))
            draft = self.service.build_draft(data, target, based_on_plan_id=parent or None)
            validation = self.service.validate_draft(draft)
            return draft, validation.warnings

        self._dispatch(button, load, self._loaded)

    def _loaded(self, result):
        draft, warnings = result
        self.draft = draft
        i = draft.inspection
        parts = i.binding["partitions"]
        info = [i.dataset_id, i.observation_id, i.engine_version, i.mode, i.rows_profiled, len(parts)]
        self.summary.value = (
            f"<b>{escape(str(i.dataset_id))}</b> · {escape(i.mode)} · {i.rows_profiled:,} 行 · "
            f"{len(i.columns)} 列 · {len(parts)} 分片"
            "<details><summary>观测和文件路径</summary>"
            + _pre(_text(info + [[(p["partition_id"], p["original_path"], p["path"]) for p in parts]]))
            + "</details>"
        )
        if warnings:
            self.summary.value += _pre("请复核字段建议：" + "、".join(warnings))
        if i.mode == "sample":
            self.summary.value += "Sample 只读浏览与预览，不能审批"
        elif not i.registered:
            self.summary.value += "当前台账没有此观测，请切换至原 Probe 台账后再审批。"
        self.muting = True
        try:
            self.quarantine.value = draft.quarantine_write_errors
            self.tokens.value = _text(draft.null_tokens)
            self.conflicts.value = draft.check_conflicts
            self.invalid.value = draft.on_invalid
            self.functions.value = draft.functions
            self.derived.value = _text(self.rules.load(draft))
            self.indexes.value = _text(draft.indexes)
        finally:
            self.muting = False
        self.grid.load(draft)
        self._refresh()
        self._invalidate()

    def _refresh(self, *_):
        options = []
        if self.draft:
            facts = self.grid.facts
            for i, f in enumerate(self.draft.fields):
                name = f["source"]
                fact = facts[name]
                risk = any(fact.get("risk_counts", {}).values()) or (fact.get("nested") or {}).get(
                    "limited"
                )
                if self.filter.value == "有风险" and not risk:
                    continue
                if (
                    self.filter.value == "候选待审"
                    and (fact.get("candidate") or {}).get("status") == "candidate"
                ):
                    continue
                if self.search.value.casefold() in name.casefold():
                    options.append((f"{i + 1} · {name}", i))
        self.grid.show(i for _, i in options)
        self.selection.options = options
        self._select()

    def _select(self, *_):
        self.muting = True
        try:
            indices = self.selection.value
            self.grid.mark(indices)
            field = self.draft.fields[indices[0]] if self.draft and len(indices) == 1 else {}
            self.editor.value = _text(field)
            self.storage.value = field.get("storage", "preserve")
        finally:
            self.muting = False

    def _toggle_row(self, i, enabled):
        chosen = set(self.selection.value)
        if enabled:
            chosen.add(i)
        else:
            chosen.discard(i)
        self.selection.value = tuple(sorted(chosen))

    def _row_edit(self, i, key, value):
        # Keep the draft editable even during a rename swap. The same service validates
        # the entire projection before preview, target inspection and approval.
        fields = self.draft.fields.copy()
        fields[i] = self.grid.change(fields[i], key, value)
        self.draft = replace(self.draft, fields=fields, target=self._target())
        self.grid.sync(i, fields[i])
        if self.selection.value == (i,):
            self._select()
        self._invalidate()

    def _infer_nulls(self, _):
        if not self.selection.value:
            self.status.value = "请先勾选要设置可空性的字段"
            return
        fields = self.draft.fields.copy()
        for i in self.selection.value:
            fact = self.grid.facts[fields[i]["source"]]
            fields[i] = dict(fields[i], nullable=bool(fact.get("confirmed_null_count")))
            self.grid.sync(i, fields[i])
        self.draft = replace(self.draft, fields=fields)
        self._select()
        self._invalidate()

    def _edit(self, changes, *, move=False, single=False):
        try:
            indices = self.selection.value
            if not self.draft or single and len(indices) != 1:
                raise ValueError("选择一个字段")
            path = self.parent.value.strip()
            parent = None
            if move:
                parent = json.loads(path) if path.startswith("[") else ([path] if path else [])
            if move and not isinstance(parent, list):
                raise ValueError("父路径必须为数组")
            draft = replace(self.draft, target=self._target())
            self.draft = self.service.edit_fields(draft, indices, changes=changes, parent=parent)
        except (ValueError, KeyError, TypeError) as exc:
            message = (
                format_path_conflict(exc.conflict)
                if isinstance(exc, PathConflictError)
                else str(exc)
            )
            self.status.value = _pre(sanitize_text(message, (self.secret.value,)))
            return
        self._invalidate()
        for i in indices:
            self.grid.sync(i, self.draft.fields[i])
        self._refresh()

    def _snapshot(self):
        if not self.draft:
            raise ValueError("请先载入来源")
        if len(self.selection.value) == 1:
            field = self.draft.fields[self.selection.value[0]]
            if (
                json.loads(self.editor.value) != field
                or field.get("storage", "preserve") != self.storage.value
            ):
                raise ValueError("Unapplied mapping")
        return replace(
            self.draft,
            target=self._target(),
            id_rule=json.loads(self.key.value),
            check_conflicts=self.conflicts.value,
            on_invalid=self.invalid.value,
            quarantine_write_errors=self.quarantine.value,
            derived=self.rules.derived(json.loads(self.derived.value)),
            functions=self.functions.value,
            indexes=json.loads(self.indexes.value),
            null_tokens=tuple(json.loads(self.tokens.value)),
        )

    def _options(self):
        return dict(limit=self.limit.value, positions=json.loads(self.positions.value or "null"))

    def _render_key_preview(self, preview):
        body = []
        for row in preview.rows:
            key, error = row.key_preview, row.error
            raw = canonical = document_id = None
            if key is not None:
                raw, canonical, document_id = key.raw_smiles, key.canonical_smiles, key.document_id
            error_text = f"{error.code} {list(error.path)}" if error else ""
            body.append(
                "<tr>"
                f"<td>{escape(str(row.source.pos.partition_id))}"
                f"#{escape(str(row.source.pos.record_index))}</td>"
                f"<td>{_cell(raw)}</td>"
                f"<td>{_cell(canonical)}</td>"
                f"<td>{_cell(document_id)}</td>"
                f"<td>{_cell(error_text or None)}</td>"
                "</tr>"
            )
        return (
            "<h4>规范 SMILES 主键只读预览（不写入业务字段）</h4>"
            "<table border='1' cellpadding='4' cellspacing='0' style='border-collapse:collapse'>"
            "<thead><tr><th>位置</th><th>原始 SMILES 值</th>"
            "<th>实际参与哈希的规范 SMILES</th><th>最终 _id</th><th>错误</th></tr></thead>"
            "<tbody>" + "".join(body) + "</tbody></table>"
        )

    def _render_preview(self, label, preview):
        self.output.value = label + _pre(_text(preview.physical_types))
        if any(row.key_preview is not None for row in preview.rows):
            self.output.value += self._render_key_preview(preview)
        for row in preview.rows:
            error = row.error
            info = [
                row.source.pos,
                row.source.raw_fields or row.source.values,
                row.document,
                [error.code, error.path] if error else None,
            ]
            self.output.value += (
                "<details><summary>"
                + escape(str(row.source.pos))
                + "</summary>"
                + _pre(_text(info))
                + "</details>"
            )

    def _show(self, preview):
        self._render_preview("预计写入", preview)

    def _show_examples(self, preview):
        self._render_preview("目标实读", preview)

    def _validate(self, b):
        draft = self._snapshot()

        def show(result):
            if result.errors:
                self.status.value = _pre(sanitize_text("、".join(result.errors), (self.secret.value,)))
                return
            count = sum(f["write"] for f in draft.fields)
            self.status.value = (
                f"Schema 校验通过 · 写入 {count} 列 · 跳过 {len(draft.fields) - count} 列 · "
                f"派生 {len(draft.derived)} 列。尚未批准。"
            )
            if result.warnings:
                self.output.value = _pre("请复核字段建议：" + "、".join(result.warnings))

        self._dispatch(b, lambda: self.service.validate_draft(draft), show)

    def _preview(self, b):
        draft, options = self._snapshot(), self._options()
        self._dispatch(b, lambda: self.service.preview_draft(draft, **options), self._show)

    def _reopen(self, b):
        run_id, options = self.run_id.value, self._options()
        self._dispatch(b, lambda: self.service.preview(run_id, **options), self._show)

    def _read_examples(self, b):
        run_id = self.run_id.value.strip()
        if not run_id:
            self.status.value = "请填写 Run ID"
            return
        conn = self._require_connection()
        if conn is None:
            return
        limit = self.limit.value
        self._dispatch(
            b,
            lambda: self.service.read_examples(run_id, connection=conn, limit=limit),
            self._show_examples,
            invalidate_on_edit=False,
        )

    def _check(self, b):
        draft, conn = self._snapshot(), self._connection()
        self._invalidate()

        def show(review):
            self.review = review
            groups = {}
            for action in review.changes["ordered_actions"]:
                groups.setdefault(action["op"], []).append(action)
            details = dict(review.changes, by_operation=groups, ddl=review.ddl, blockers=review.blockers)
            if review.blockers:
                headline = "阻断审批：" + "、".join(review.blockers)
            else:
                headline = "检查通过 · " + (
                    "，".join(f"{op} × {len(v)}" for op, v in groups.items()) or "无结构变化"
                )
            self.output.value = (
                _pre(headline)
                + _pre("\n".join(review.ddl))
                + "<details><summary>目标结构与完整差异</summary>"
                + _pre(_text(details))
                + "</details>"
            )
            self.approve.disabled = bool(
                review.blockers or draft.inspection.mode != "full" or not draft.inspection.registered
            )
            self.approval_id = uuid4().hex

        self._dispatch(b, lambda: self.service.check_target(draft, connection=conn), show)

    def _approve(self, b):
        if self.approve.disabled or not self.review:
            return
        if not self.reviewer.value.strip():
            self.status.value = "请先填写审批人，再重新检查目标。"
            return
        self.plan = self.service.approve_plan(
            self._snapshot(),
            connection=self._connection(),
            review_id=self.review.review_id,
            reviewer=self.reviewer.value,
            request_id=self.approval_id,
        )
        self.status.value = _pre("Plan " + self.plan.plan_id)
        self.create_id = uuid4().hex
        self.approve.disabled = True
        self.create.disabled = False

    def _create(self, b):
        if not self.plan or b.disabled:
            return
        opts = {"max_rejected": int(self.reject_limit.value)} if self.reject_limit.value else {}
        if self.package_rows.value != DEFAULT_PACKAGE_ROWS:
            opts["package_rows"] = self.package_rows.value
            if self.plan.payload["target_identity"]["backend"] == "mongodb":
                opts["mongo_write_rows"] = DEFAULT_PACKAGE_ROWS
        run = self.service.create_run(self.plan.plan_id, request_id=self.create_id, options=opts)
        self.run_id.value = run.run_id
        self.status.value = "prepared · 尚未启动"
        self._render_run(run)
        b.disabled = True

    def refresh_run(self):
        run_id = self.run_id.value.strip()
        if not run_id:
            return None
        summary = self.service.get_run(run_id)
        self._render_run(summary)
        return summary

    def attach_run(self, run_id=None):
        if run_id is not None:
            self.muting = True
            try:
                self.run_id.value = run_id
            finally:
                self.muting = False
        rid = self.run_id.value.strip()
        if not rid:
            raise ValueError("请填写 Run ID")
        summary = self.service.get_run(rid)
        plan = self.service.get_plan(summary.plan_id)
        self.plan = plan
        tid = plan.payload["target_identity"]
        self.muting = True
        try:
            self.backend.value = tid["backend"]
            self.database.value = tid["database"]
            self.schema.value = tid.get("schema") or "public"
            self.name.value = tid["name"]
        finally:
            self.muting = False
        self._render_run(summary)
        if summary.status in _ACTIVE:
            self.status.value = "已挂接活跃运行轮询"
            self._ensure_polling(rid)
        else:
            self._stop_polling()
            if self.connection_mode.value == "direct" and not self.secret.value.strip():
                self.status.value = "运行未在执行；若需继续运行、读取目标实读或对账，请重新输入目标连接串"
            else:
                self.status.value = f"已加载运行（{summary.status.value}）"
        return summary

    def _attach(self, b):
        run_id = self.run_id.value.strip()
        if not run_id:
            self.status.value = "请填写 Run ID"
            return

        def work():
            summary = self.service.get_run(run_id)
            plan = self.service.get_plan(summary.plan_id)
            return summary, plan

        def accept(res):
            summary, plan = res
            self.plan = plan
            tid = plan.payload["target_identity"]
            self.muting = True
            try:
                self.backend.value = tid["backend"]
                self.database.value = tid["database"]
                self.schema.value = tid.get("schema") or "public"
                self.name.value = tid["name"]
            finally:
                self.muting = False
            self._render_run(summary)
            if summary.status in _ACTIVE:
                self.status.value = "已挂接活跃运行轮询"
                self._ensure_polling(run_id)
            else:
                self._stop_polling()
                if self.connection_mode.value == "direct" and not self.secret.value.strip():
                    self.status.value = (
                        "运行未在执行；若需继续运行、读取目标实读或对账，请重新输入目标连接串"
                    )
                else:
                    self.status.value = f"已加载运行（{summary.status.value}）"

        self._dispatch(b, work, accept, invalidate_on_edit=False)

    def _start(self, b):
        if b.disabled:
            return
        run_id = self.run_id.value.strip()
        if not run_id:
            self.status.value = "请填写 Run ID"
            return
        current = self.service.get_run(run_id)
        if current.status in _ACTIVE:
            self._render_run(current)
            self.status.value = "运行已在执行中，已挂接轮询"
            self._ensure_polling(run_id)
            return
        conn = self._require_connection()
        if conn is None:
            return
        budget = self._parse_budget()
        sig = (run_id, current.revision, budget)
        if self._start_token and self._start_token[:3] == sig:
            req_id = self._start_token[3]
        else:
            req_id = uuid4().hex
            self._start_token = (*sig, req_id)

        def work():
            return self.service.start_run(
                run_id,
                connection=conn,
                request_id=req_id,
                expected_revision=current.revision,
                max_records=budget,
            )

        def accept(summary):
            self._start_token = None
            self._render_run(summary)
            if summary.status in _ACTIVE:
                self._ensure_polling(run_id)
            else:
                self._stop_polling()

        self._dispatch(b, work, accept, invalidate_on_edit=False)

    def _pause(self, b):
        run_id = self.run_id.value.strip()
        if not run_id:
            self.status.value = "请填写 Run ID"
            return

        def accept(summary):
            self._render_run(summary)

        self._dispatch(b, lambda: self.service.request_pause(run_id), accept, invalidate_on_edit=False)

    def _browse_outcomes(self, b):
        run_id = self.run_id.value.strip()
        if not run_id:
            self.status.value = "请填写 Run ID"
            return
        kind = self.outcome_kind.value
        stage = self.outcome_stage.value or None
        limit = self.outcome_limit.value
        offset = self.outcome_page.value * limit

        def accept(page):
            options = []
            for row in page.items:
                pos = SourcePos(row["partition_id"], row["record_index"])
                label = (
                    f"{pos.partition_id}#{pos.record_index} | _id={row.get('document_id')} | "
                    f"code={row.get('reason_code')} | stage={row.get('stage', kind)}"
                )
                if row.get("reason") and row.get("reason") != row.get("reason_code"):
                    label += f" | {row['reason']}"
                options.append((label, pos))
            self.outcome_list.options = options
            self.output.value = f"<div>共 {page.total} 条（当前页 {len(page.items)} 条）</div>" + _pre(
                _text(page.items)
            )

        self._dispatch(
            b,
            lambda: self.service.list_outcomes(run_id, kind=kind, stage=stage, offset=offset, limit=limit),
            accept,
            invalidate_on_edit=False,
        )

    def _reconcile(self, b):
        run_id = self.run_id.value.strip()
        if not run_id:
            self.status.value = "请填写 Run ID"
            return
        conn = self._require_connection()
        if conn is None:
            return
        if self.verify_skipped.value:
            verify = "all"
        elif self.outcome_kind.value == "skipped" and self.outcome_list.value:
            verify = list(self.outcome_list.value)
        else:
            verify = None
        applied = [x.strip() for x in self.applied_runs.value.split(",") if x.strip()]

        def accept(rec):
            self._last_reconciliation = rec
            self.reconcile_output.value = _pre(
                _text(
                    dict(
                        outstanding=[list(p) for p in rec.outstanding],
                        outstanding_count=len(rec.outstanding),
                        conflicts={
                            f"{p.partition_id}#{p.record_index}": v for p, v in rec.conflicts.items()
                        },
                        verified=rec.verified,
                        unchecked=rec.unchecked,
                    )
                )
            )

        self._dispatch(
            b,
            lambda: self.service.reconcile(run_id, connection=conn, applied=applied, verify_skipped=verify),
            accept,
            invalidate_on_edit=False,
        )

    def _create_repair(self, b):
        parent_run_id = self.run_id.value.strip()
        if not parent_run_id:
            self.status.value = "请填写父 Run ID"
            return
        mode = self.repair_kind.value
        plan_id = self.repair_plan_id.value.strip() or None
        applied = [x.strip() for x in self.applied_runs.value.split(",") if x.strip()]
        verify = "all" if self.verify_skipped.value else None
        conn = None
        if mode == "selected":
            kinds = ()
            positions = list(self.outcome_list.value)
        else:
            kinds = (mode,)
            positions = None
            if mode == "outstanding" and (verify is not None or applied):
                conn = self._require_connection()
                if conn is None:
                    return
        req_id = uuid4().hex

        def work():
            return self.service.create_repair_run(
                parent_run_id,
                plan_id=plan_id,
                request_id=req_id,
                kinds=kinds,
                positions=positions,
                connection=conn,
                verify_skipped=verify,
                applied=applied,
            )

        def accept(summary):
            self.muting = True
            try:
                self.run_id.value = summary.run_id
            finally:
                self.muting = False
            self._render_run(summary)
            self.status.value = f"已创建补写运行 {escape(summary.run_id)}（prepared）"

        self._dispatch(b, work, accept, invalidate_on_edit=False)

    def _authorized_link(self, path: Path) -> str:
        if self.jupyter_root is None:
            return ""
        resolved = path.expanduser().resolve()
        work_root = self.service.work_root
        try:
            if not resolved.is_relative_to(work_root) or not resolved.is_relative_to(self.jupyter_root):
                return ""
            rel = resolved.relative_to(self.jupyter_root).as_posix()
        except ValueError:
            return ""
        return f' <a href="{escape(rel)}" target="_blank">下载输出</a>'

    def _export(self, b):
        run_id = self.run_id.value.strip()
        dest = self.export_path.value.strip()
        if not run_id or not dest:
            self.status.value = "请填写 Run ID 与导出路径"
            return
        kind = self.export_kind.value

        def work():
            if kind == "result":
                return self.service.export_result(run_id, dest)
            sel = list(self.outcome_list.value) if self.outcome_list.value else None
            return self.service.export_outcomes(run_id, dest, kind=kind, selection=sel)

        def accept(path):
            link = self._authorized_link(path)
            self.output.value = f"已导出：{escape(str(path))}{link}"

        self._dispatch(b, work, accept, invalidate_on_edit=False)


def notebook_ui(service, *, jupyter_root=None, probe_result=None, connection=None, poll_interval=5.0):
    """Build ipywidgets panel bound to one IngestionService."""
    old = _mounted.get(service)
    if old and old():
        old().detach()
    panel = _Panel(
        service, probe_result, connection, jupyter_root=jupyter_root, poll_interval=poll_interval
    )
    _mounted[service] = ref(panel)
    return panel.box
