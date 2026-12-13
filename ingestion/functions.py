"""Only explicitly trusted source is evaluated. This is not a sandbox."""
import inspect
from pathlib import Path

from .models import digest


def bind_source(source, calls):
    namespace = {}
    try:
        exec(compile(source, "<approved functions>", "exec"), namespace)
        for call in calls:
            fn = namespace[call["function"]]
            inspect.signature(fn).bind(*([None] * len(call["inputs"])))
            if inspect.iscoroutinefunction(fn) or inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn):
                raise ValueError
    except Exception:
        raise ValueError("Invalid trusted function or positional signature") from None
    return namespace


def snapshot(draft, calls, python_file, *, namespace=None):
    if not calls:
        return None
    text = Path(python_file).read_bytes().decode("utf-8") if python_file is not None else draft.functions
    bound = bind_source(text, calls)
    if namespace is not None:
        namespace.update(bound)
    return {"source": text, "sha256": digest(text)}


def reopen_functions(plan):
    payload = plan.payload
    frozen = payload["functions"]
    if not frozen:
        return {}
    if digest(frozen["source"]) != frozen["sha256"]:
        raise ValueError("Function digest mismatch")
    calls = [r for r in [payload["id_rule"], *payload["derived"]] if r.get("function")]
    return bind_source(frozen["source"], calls)
