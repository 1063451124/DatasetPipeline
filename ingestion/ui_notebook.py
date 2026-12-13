"""Draft editor. Only the service may inspect sources, validate rules or persist approvals."""

import asyncio
import json
from dataclasses import replace
from html import escape
from uuid import uuid4
from weakref import WeakKeyDictionary, ref

from .models import Connection, Target

_mounted = WeakKeyDictionary()


def _text(value):
    return json.dumps(value, ensure_ascii=False, default=str, indent=2)


def _pre(value):
    return "<pre>" + escape(str(value)) + "</pre>"


class _Panel:
    def __init__(self, service, probe_result, connection):
        import ipywidgets as w

        self.service = service
        self.draft = self.review = self.plan = None
        self.revision = self.request = 0
        self.active = True
        self.listeners = []
        self.muting = False
        self.approval_id = self.create_id = None

        def button(label, callback):
            widget = w.Button(description=label)

            def guarded(b):
                if not self.active or b.disabled:
                    return
                try:
                    callback(b)
                except Exception as exc:
                    self.status.value = f"操作失败（{type(exc).__name__}），请核对输入并应用字段和存法修改"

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
        self.key = text("主键规则", '{"mode":"generated"}')
        self.conflicts = w.Checkbox(description="检查同键异值", value=True)
        self.invalid = w.Dropdown(options=["quarantine", "stop"], description="行错误")
        self.reject_limit = text("累计拒收上限")
        self.notice = w.HTML()
        self.summary = w.HTML()
        self.status = w.HTML()
        self.output = w.HTML()
        self.search = text("筛选字段")
        self.filter = w.Dropdown(options=["全部", "候选待审", "有风险"])
        self.selection = w.SelectMultiple(rows=7, layout=w.Layout(width="95%"))
        self.parent = text("父路径段", "[]")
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
        self.probe = probe_result
        self.load = button("载入来源", self._load)
        self.preview = button("预览草案", self._preview)
        self.check = button("检查目标", self._check)
        self.approve = button("批准计划", self._approve)
        self.create = button("创建运行", self._create)
        self.reopen = button("重开运行预览", self._reopen)
        self.save = button("应用字段规则", lambda _: self._edit(json.loads(self.editor.value), single=True))
        self.move = button("移入父对象", lambda _: self._edit({}, move=True))
        self.skip = button("跳过", lambda _: self._edit({"write": False}))
        self.write = button("写入", lambda _: self._edit({"write": True}))
        self.apply_storage = button("应用存法", lambda _: self._edit({"storage": self.storage.value}))
        self.box = w.VBox(
            [
                self.input,
                self.observation,
                self.overrides,
                self.parent_plan,
                self.load,
                self.summary,
                w.HBox([self.backend, self.database, self.schema, self.name]),
                self.connection_mode,
                self.secret,
                self.key,
                w.HBox([self.conflicts, self.invalid, self.reject_limit]),
                self.notice,
                w.HBox([self.search, self.filter]),
                self.selection,
                w.HBox([self.parent, self.move, self.skip, self.write]),
                w.HBox([self.storage, self.apply_storage]),
                self.editor,
                self.save,
                self.derived,
                self.functions,
                self.indexes,
                self.tokens,
                w.HBox([self.limit, self.positions, self.preview]),
                self.reviewer,
                w.HBox([self.check, self.approve]),
                w.HBox([self.create, self.run_id, self.reopen]),
                self.status,
                self.output,
            ]
        )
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

    def _listen(self, w, fn):
        w.observe(fn, names="value")
        self.listeners.append((w, fn, False))

    def detach(self):
        self.active = False
        for w, fn, button in self.listeners:
            if button:
                w.on_click(fn, remove=True)
            else:
                w.unobserve(fn, names="value")
        self.listeners.clear()

    def _cancel(self, *_):
        self.request += 1
        self.output.value = ""

    def _source_changed(self, *_):
        self.draft = None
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
        self.notice.value = "" if self.conflicts.value else "重复键将跳过，不自动比较其他字段"

    def _target(self):
        if self.backend.value == "mongodb":
            return Target.mongo(self.database.value, self.name.value)
        return Target.postgres(self.database.value, self.schema.value, self.name.value)

    def _connection(self):
        return Connection(self.connection_mode.value, self.secret.value)

    def _dispatch(self, button, work, accept):
        """The revision invalidates edits. Request order also guards repeated reads."""
        self.request += 1
        token = self.revision, self.request
        button.disabled = True
        self.status.value = "处理中"
        self.output.value = ""

        def current():
            return self.active and token == (self.revision, self.request)

        def finish(value=None, error=None):
            try:
                if current():
                    if error:
                        self.status.value = f"操作失败（{type(error).__name__}），请检查输入与连接"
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
        self.summary.value = _pre(
            _text(info + [[(p["partition_id"], p["original_path"], p["path"]) for p in parts]])
        )
        if warnings:
            self.summary.value += _pre("请复核字段建议：" + "、".join(warnings))
        if i.mode == "sample":
            self.summary.value += "Sample 只读浏览与预览，不能审批"
        self.muting = True
        try:
            self.key.value = _text(draft.id_rule or {"mode": "generated"})
            self.tokens.value = _text(draft.null_tokens)
            self.conflicts.value = draft.check_conflicts
            self.invalid.value = draft.on_invalid
            self.functions.value = draft.functions
            self.derived.value = _text(draft.derived)
            self.indexes.value = _text(draft.indexes)
        finally:
            self.muting = False
        self._refresh()
        self._invalidate()

    def _refresh(self, *_):
        options = []
        if self.draft:
            facts = self.draft.inspection.fields
            for i, f in enumerate(self.draft.fields):
                name = f["source"]
                fact = facts[name]
                risk = any(fact.get("risk_counts", {}).values()) or (fact.get("nested") or {}).get("limited")
                if self.filter.value == "有风险" and not risk:
                    continue
                if (
                    self.filter.value == "候选待审"
                    and (fact.get("candidate") or {}).get("status") == "candidate"
                ):
                    continue
                if self.search.value.casefold() in name.casefold():
                    options.append(
                        (f"{i}  {name} → {f['path']}   {f['type']}   {f.get('description') or ''}", i)
                    )
        self.selection.options = options
        self._select()

    def _select(self, *_):
        self.muting = True
        try:
            indices = self.selection.value
            field = self.draft.fields[indices[0]] if self.draft and len(indices) == 1 else {}
            self.editor.value = _text(field)
            self.storage.value = field.get("storage", "preserve")
        finally:
            self.muting = False

    def _edit(self, changes, *, move=False, single=False):
        try:
            indices = self.selection.value
            if not self.draft or single and len(indices) != 1:
                raise ValueError("选择一个字段")
            parent = json.loads(self.parent.value) if move else None
            if move and not isinstance(parent, list):
                raise ValueError("父路径必须为数组")
            draft = replace(self.draft, target=self._target())
            self.draft = self.service.edit_fields(draft, indices, changes=changes, parent=parent)
        except (ValueError, KeyError, TypeError) as exc:
            self.status.value = _pre(str(exc))
            return
        self._invalidate()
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
            derived=json.loads(self.derived.value),
            functions=self.functions.value,
            indexes=json.loads(self.indexes.value),
            null_tokens=tuple(json.loads(self.tokens.value)),
        )

    def _options(self):
        return dict(limit=self.limit.value, positions=json.loads(self.positions.value or "null"))

    def _show(self, preview):
        self.output.value = "预计写入" + _pre(_text(preview.physical_types))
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

    def _preview(self, b):
        draft, options = self._snapshot(), self._options()
        self._dispatch(b, lambda: self.service.preview_draft(draft, **options), self._show)

    def _reopen(self, b):
        run_id, options = self.run_id.value, self._options()
        self._dispatch(b, lambda: self.service.preview(run_id, **options), self._show)

    def _check(self, b):
        draft, conn = self._snapshot(), self._connection()
        self._invalidate()

        def show(review):
            self.review = review
            groups = {}
            for action in review.changes["ordered_actions"]:
                groups.setdefault(action["op"], []).append(action)
            self.output.value = _pre(
                _text(dict(review.changes, by_operation=groups, ddl=review.ddl, blockers=review.blockers))
            )
            self.approve.disabled = bool(
                review.blockers or draft.inspection.mode != "full" or not draft.inspection.registered
            )
            self.approval_id = uuid4().hex

        self._dispatch(b, lambda: self.service.check_target(draft, connection=conn), show)

    def _approve(self, b):
        if self.approve.disabled or not self.review:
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
        run = self.service.create_run(self.plan.plan_id, request_id=self.create_id, options=opts)
        self.run_id.value = run.run_id
        self.status.value = "prepared · 尚未启动"
        b.disabled = True


def notebook_ui(service, *, jupyter_root=None, probe_result=None, connection=None):
    """PR2 has no downloadable outputs; never publish arbitrary paths as file links."""
    old = _mounted.get(service)
    if old and old():
        old().detach()
    panel = _Panel(service, probe_result, connection)
    _mounted[service] = ref(panel)
    return panel.box
