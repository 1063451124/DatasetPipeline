"""Shared integer-array recommendation rule."""
from .models import NestedObservation


def integer_array_type(counts: dict[str, int], nested: NestedObservation) -> str | None:
    nonnull = sum(value for kind, value in counts.items()
                  if kind not in {"strong_null_marker", "weak_null_marker"})
    if (not nonnull or 100 * counts.get("json_array", 0) < 80 * nonnull
            or not nested.arrays_with_integers or nested.other_arrays
            or nested.max_array_width not in {8, 16, 32, 64, 128, 129}):
        return None
    member = "integer_text" if nested.max_array_width == 129 else f"int{nested.max_array_width}"
    return f"array<{member}>"
