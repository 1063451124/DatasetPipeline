import inspect
import sys
import tokenize
from collections.abc import Sequence
from pathlib import Path
from types import ModuleType
from uuid import uuid4

from .models import PythonCall, PythonSource


def load_and_validate_python(
    python_file: Path,
    calls: Sequence[PythonCall],
) -> PythonSource:
    if python_file.suffix != ".py":
        raise ValueError(f"Expected a local .py file: {python_file}")
    path = python_file.resolve(strict=True)
    with tokenize.open(path) as stream:
        source = stream.read()

    module = ModuleType(f"_ingestion_functions_{uuid4().hex}")
    module.__file__ = str(path)
    sys.modules[module.__name__] = module
    try:
        exec(compile(source, str(path), "exec"), vars(module))
        for call in calls:
            fn = vars(module).get(call.function)
            if not callable(fn):
                raise ValueError(f"{path}: {call.function!r} is missing or is not callable")
            try:
                inspect.signature(fn).bind(*([None] * len(call.inputs)))
            except (TypeError, ValueError) as error:
                raise ValueError(
                    f"{path}: {call.function!r} does not accept "
                    f"{len(call.inputs)} positional input(s): {error}"
                ) from error
    finally:
        del sys.modules[module.__name__]
    return PythonSource(filename=str(path), source=source)
