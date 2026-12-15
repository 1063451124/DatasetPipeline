"""Select a business adapter without importing database drivers at startup."""

from importlib import import_module


_ADAPTERS = {"mongodb": (".mongo", "MongoAdapter"), "postgresql": (".postgres", "PostgresAdapter")}


def adapter_for(target, known_target):
    try:
        module, name = _ADAPTERS[target.backend]
    except KeyError:
        raise NotImplementedError("Unsupported business backend") from None
    return getattr(import_module(module, __package__), name)(known_target)
