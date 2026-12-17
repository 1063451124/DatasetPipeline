"""Notebook view of a PlanDraft. Row identities are projection indices, never column names."""

import json
from html import escape
from types import SimpleNamespace


def _html(value):
    return escape(str(value))


def _widget(w, cls, **kw):
    return cls(layout=w.Layout(width="100%", min_width="0"), **kw)


class FieldGrid:
    """Edit a single draft in place on screen, preserving widgets and focus across keystrokes."""

    columns = "34px minmax(138px,1fr) 80px minmax(135px,1fr) 148px 48px 83px 94px minmax(180px,1.5fr)"
    headings = (
        "选",
        "源列 / Probe 建议",
        "操作",
        "目标字段",
        "目标类型",
        "可空",
        "截断位数",
        "说明来源",
        "字段描述",
    )

    def __init__(self, w, types, update, select):
        self.w, self.types, self.update, self.select = w, types, update, select
        self.rows = []
        self.listeners = []
        self.busy = False
        self.visible = ()
        self.facts = {}
        self.count = w.HTML()
        self.head = self._line([w.HTML(f"<b>{label}</b>") for label in self.headings])
        self.body = w.VBox(layout=w.Layout(max_height="440px", overflow="auto"))
        self.table = w.Box(
            [w.VBox([self.head, self.body], layout=w.Layout(min_width="1030px", width="100%"))],
            layout=w.Layout(overflow="auto", width="100%"),
        )
        self.evidence = w.Dropdown(description="探查证据", layout=w.Layout(width="80%"))
        self.detail = w.HTML(layout=w.Layout(max_height="260px", overflow="auto"))

    def _line(self, children):
        return self.w.GridBox(
            children,
            layout=self.w.Layout(
                grid_template_columns=self.columns,
                grid_gap="5px",
                align_items="center",
                padding="4px",
                flex="0 0 auto",
            ),
        )

    def detach(self):
        for widget, callback in self.listeners:
            widget.unobserve(callback, names="value")
        self.listeners.clear()

    def _listen(self, widget, callback):
        widget.observe(callback, names="value")
        self.listeners.append((widget, callback))

    def load(self, draft):
        self.detach()
        self.body.children = ()
        for row in self.rows:
            for widget in vars(row).values():
                widget.close()
        self.rows = []
        self.facts = draft.inspection.fields if draft else {}
        self.evidence.options = list(draft.inspection.columns) if draft else []
        self.evidence.index = 0 if self.facts else None
        self._listen(self.evidence, self._details)
        self._details()
        for i, field in enumerate(draft.fields if draft else ()):
            self.rows.append(self._row(i))
            self.sync(i, field)

    def _details(self, *_):
        fact = self.facts.get(self.evidence.value)
        if not fact:
            self.detail.value = ""
            return
        data = {
            k: fact[k]
            for k in (
                "description",
                "candidate",
                "confirmed_null_count",
                "risk_counts",
                "native",
                "numeric",
                "nested",
                "evidence",
            )
            if k in fact
        }
        self.detail.value = "<pre>" + _html(json.dumps(data, ensure_ascii=False, indent=2)) + "</pre>"

    def _row(self, i):
        w = self.w

        def drop(options):
            return _widget(w, w.Dropdown, options=options)

        def tick():
            return _widget(w, w.Checkbox, indent=False)

        row = SimpleNamespace(
            selected=tick(),
            label=w.HTML(),
            write=drop([("写入", True), ("跳过", False)]),
            name=_widget(w, w.Text, continuous_update=False),
            kind=drop(self.types),
            nullable=tick(),
            places=drop([("不截断", None)] + [(str(j), j) for j in range(9)]),
            mode=drop([("继承", "inherit"), ("手改", "manual"), ("清空", "clear")]),
            desc=w.Textarea(layout=w.Layout(width="100%", height="3.3em"), continuous_update=False),
        )
        row.box = self._line(list(vars(row).values()))
        self._listen(row.selected, lambda e: None if self.busy else self.select(i, e.new))
        for key in ("write", "name", "kind", "nullable", "places", "mode", "desc"):
            self._listen(
                getattr(row, key), lambda e, k=key: None if self.busy else self.update(i, k, e.new)
            )
        return row

    def change(self, field, key, value):
        """Return a new raw form value. The service validates the full draft before use."""
        item = field.copy()
        if key == "name":
            item["path"] = [*field["path"][:-1], value]
        elif key == "kind":
            item["type"] = value
            if value != "float64":
                item.pop("truncate_places", None)
        elif key == "places":
            if value is None:
                item.pop("truncate_places", None)
            else:
                item["truncate_places"] = value
        elif key == "desc":
            item.update(
                description_mode="manual" if value.strip() else "clear",
                description=value if value.strip() else None,
            )
        elif key == "mode":
            item["description_mode"] = value
            if value == "inherit":
                item["description"] = self.facts[field["source"]].get("description")
            elif value == "clear":
                item["description"] = None
        else:
            item[key] = value
        return item

    def sync(self, i, field):
        self.busy = True
        try:
            row = self.rows[i]
            name = field["source"]
            fact = self.facts[name]
            hint = (fact.get("candidate") or {}).get("recommended_logical_type") or "无建议"
            parent = field["path"][:-1]
            context = "父级 " + json.dumps(parent, ensure_ascii=False) if parent else ""
            row.label.value = (
                f"<b>{_html(name)}</b><br><small>{_html(hint)} · 空值 "
                f"{_html(fact.get('confirmed_null_count', 0))}<br>{_html(context)}</small>"
            )
            row.name.value = field["path"][-1]
            row.write.value = field["write"]
            kind = field["type"]
            if kind not in row.kind.options:
                row.kind.options = (*self.types, kind)
            row.kind.value = kind
            row.nullable.value = field["nullable"]
            row.places.value = field.get("truncate_places")
            row.places.disabled = kind != "float64" or not field["write"]
            row.mode.value = field["description_mode"]
            row.desc.value = field.get("description") or ""
        finally:
            self.busy = False

    def show(self, indices):
        self.visible = tuple(indices)
        self.body.children = tuple(self.rows[i].box for i in self.visible)

    def mark(self, indices):
        self.busy = True
        try:
            chosen = set(indices)
            for i, row in enumerate(self.rows):
                row.selected.value = i in chosen
            self.count.value = f"显示 {len(self.visible)} / {len(self.rows)} 列 · 已选 {len(chosen)} 列"
        finally:
            self.busy = False
