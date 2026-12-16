"""Form controls for key rules and built-in molecular projections."""

import json


class RuleControls:
    def __init__(self, w, watch, changed):
        self.syncing = False
        self.columns = ()
        self.key = w.Text(
            description="主键规则", value='{"mode":"generated"}', layout=w.Layout(width="95%")
        )
        self.mode = w.Dropdown(
            description="主键方式",
            options=[
                ("源列", "source"),
                ("规范 SMILES 哈希", "smiles"),
                ("生成 UUID", "generated"),
                ("Python 函数", "python"),
            ],
            value="generated",
        )
        self.column = w.Dropdown(description="主键输入列", options=[("请选择", None)])
        self.kind = w.Dropdown(description="主键类型", options=[("字符串", "string"), ("整数", "integer")])
        self.primary = w.Box([self.mode, self.column, self.kind], layout=w.Layout(flex_flow="row wrap"))
        self.source = w.Dropdown(description="分子源列")
        self.molecules = {}
        for name in ("SMILES", "flat_smiles", "is_flat"):
            enabled = w.Checkbox(description=name, indent=False)
            path = w.Text(description="目标字段", value=name)
            self.molecules[name] = (enabled, path)
            watch(enabled, changed)
            watch(path, changed)
        watch(self.source, changed)
        self.molecular = w.VBox([self.source, *(w.HBox(pair) for pair in self.molecules.values())])
        watch(self.key, self._read_key)
        for ctrl in (self.mode, self.column, self.kind):
            watch(ctrl, self._write_key)
        self._read_key()

    def _read_key(self, *_):
        if self.syncing:
            return
        self.syncing = True
        try:
            rule = json.loads(self.key.value)
            if not isinstance(rule, dict) or rule.get("mode") not in {v for _, v in self.mode.options}:
                return
            self.mode.value = rule["mode"]
            self.column.value = rule.get("source") if rule.get("source") in self.columns else None
            self.kind.value = "integer" if rule.get("type") == "integer" else "string"
            self.column.disabled = self.mode.value not in ("source", "smiles")
            self.kind.disabled = self.mode.value not in ("source", "python")
        except json.JSONDecodeError:
            pass  # The JSON editor may contain incomplete input. _snapshot parses it before use.
        finally:
            self.syncing = False

    def _write_key(self, *_):
        if self.syncing:
            return
        mode = self.mode.value
        rule = {"mode": mode}
        if mode in ("source", "smiles"):
            rule["source"] = self.column.value
        if mode in ("source", "python"):
            rule["type"] = self.kind.value
        if mode == "python":
            try:
                current = json.loads(self.key.value)
            except json.JSONDecodeError:
                current = {}
            if isinstance(current, dict) and current.get("mode") == "python":
                rule.update({k: current[k] for k in ("function", "inputs") if k in current})
        self.key.value = json.dumps(rule, ensure_ascii=False)

    def load(self, draft):
        self.columns = draft.inspection.columns
        self.syncing = True
        try:
            options = [("请选择", None), *((n, n) for n in self.columns)]
            self.column.options = self.source.options = options
            self.key.value = json.dumps(draft.id_rule or {"mode": "generated"}, ensure_ascii=False)
        finally:
            self.syncing = False
        self._read_key()
        self.source.value = "smiles" if "smiles" in self.columns else None
        for name, (enabled, target) in self.molecules.items():
            enabled.value, target.value = False, name
        # Do not silently simplify inherited multi-source, nested or annotated projections.
        extra = []
        for field in draft.derived:
            name = field.get("molecule")
            if name in self.molecules and field.get("source") in self.columns and len(field["path"]) == 1:
                enabled, target = self.molecules[name]
                if not any(box.value for box, _ in self.molecules.values()):
                    self.source.value = field["source"]
                if not enabled.value and field == self._projection(name, field["path"][0]):
                    enabled.value, target.value = True, field["path"][0]
                    continue
            extra.append(field)
        if self.derived(extra) != draft.derived:
            # Preserve the approved order exactly when the simple form cannot represent it.
            for enabled, _ in self.molecules.values():
                enabled.value = False
            return draft.derived
        return extra

    def _projection(self, name, target):
        return {
            "molecule": name,
            "source": self.source.value,
            "path": [target],
            "type": "boolean" if name == "is_flat" else "string",
            "nullable": True,
        }

    def derived(self, extra):
        if not isinstance(extra, list):
            raise TypeError("衍生规则必须是数组")
        return [
            *extra,
            *(
                self._projection(name, target.value)
                for name, (enabled, target) in self.molecules.items()
                if enabled.value
            ),
        ]
