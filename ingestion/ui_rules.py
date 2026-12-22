"""Form controls for key rules and built-in molecular projections."""

import json

SMILES_HINT = (
    "<small><b>原始 SMILES 输入列</b>：会自动规范化为保留立体信息的 SMILES，"
    "再取 SHA-256 十六进制前 20 位作为 _id（例如 OCC 与 CCO 都规范为 CCO）。"
    "分子派生字段（SMILES / flat_smiles / is_flat）是否写出不影响主键。"
    "SMILES 保留立体信息，flat_smiles 去除立体信息。"
    "「预览草案」只读并排显示原始值、实际参与哈希的规范 SMILES 与最终 _id，不写入业务字段。</small>"
)
CASE_COLLISION_HINT = (
    "目标路径大小写冲突（Case collision）：可把原始 SMILES 列的目标路径改名为 raw_smiles，"
    "或把该列设为不写出（write=false，跳过原列写入）。不会自动改名、删列或关闭冲突检查。"
)
CASE_COLLISION_GENERIC = (
    "目标路径大小写冲突（Case collision）：请调整冲突字段的目标路径，使其不因大小写折叠而重复。"
    "不会自动改名、删列或关闭冲突检查。"
)
MOLECULE_HINT = (
    "<small>派生字段仅按需写出，不影响主键计算。SMILES 保留立体信息；flat_smiles 去除立体信息；"
    "is_flat 表示两者相同。若原始列目标路径与派生目标路径大小写冲突，"
    "请把原始列目标路径改名为 raw_smiles，或把原列设为不写出（write=false，跳过原列写入）。</small>"
)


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
        self.hint = w.HTML(layout=w.Layout(width="100%"))
        self.primary = w.Box(
            [self.mode, self.column, self.kind, self.hint], layout=w.Layout(flex_flow="row wrap")
        )
        self.source = w.Dropdown(description="分子源列")
        self.molecule_hint = w.HTML(MOLECULE_HINT, layout=w.Layout(width="100%"))
        self.molecules = {}
        for name in ("SMILES", "flat_smiles", "is_flat"):
            enabled = w.Checkbox(description=name, indent=False)
            path = w.Text(description="目标字段", value=name)
            self.molecules[name] = (enabled, path)
            watch(enabled, changed)
            watch(path, changed)
        watch(self.source, changed)
        self.molecular = w.VBox(
            [self.source, self.molecule_hint, *(w.HBox(pair) for pair in self.molecules.values())]
        )
        watch(self.key, self._read_key)
        watch(self.mode, self._mode_view)
        for ctrl in (self.mode, self.column, self.kind):
            watch(ctrl, self._write_key)
        self._read_key()

    def _mode_view(self, *_):
        smiles = self.mode.value == "smiles"
        self.column.description = "原始 SMILES 输入列" if smiles else "主键输入列"
        self.hint.value = SMILES_HINT if smiles else ""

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
            self._mode_view()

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
