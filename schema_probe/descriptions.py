"""Shared report writeback validation and atomic binary writes."""
import os
from pathlib import Path
import tempfile

from .models import read_report, validate_report
from .runner import _atomic_json


def atomic_write_bytes(path: Path, payload: bytes) -> None:
    """Atomically write raw bytes to disk via temporary file + fsync + replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="wb", dir=path.parent, prefix=".probe-", delete=False) as stream:
            temporary = stream.name
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary and os.path.exists(temporary):
            os.unlink(temporary)


def write_descriptions(
    report_path: str | Path,
    observation_id: str,
    descriptions: dict[str, str],
    output_path: str | Path | None = None,
) -> tuple[Path, int]:
    """Validate observation identity and field keys, then persist updated field descriptions."""
    source = Path(report_path).expanduser()
    output = Path(output_path).expanduser() if output_path is not None else source.parent / "reviewed" / "probe_report.json"
    if output.resolve() == source.resolve():
        raise ValueError("回填后的报告路径必须与原报告不同")
    report = read_report(source)
    if observation_id != report.observation_id:
        raise ValueError("填写文件与所选报告的观察编号不匹配")
    if set(descriptions) != set(report.columns):
        raise ValueError("填写文件与报告字段清单不一致")

    count = 0
    for name, value in descriptions.items():
        if not isinstance(value, str):
            raise ValueError(f"字段 {name} 的描述必须是文本")
        cleaned = value.strip()
        report.fields[name].description = cleaned or None
        if cleaned:
            count += 1

    errors = validate_report(report)
    if errors:
        raise ValueError("; ".join(errors))
    _atomic_json(output, report.to_dict())
    return output.resolve(), count
