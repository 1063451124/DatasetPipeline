"""Schema Probe."""
import re

__version__ = "2.3.5"
DUCKDB_REQUIREMENT = ">=1.2.0,<3"


def require_duckdb():
    """Load the supported DuckDB runtime for a scan."""
    try:
        import duckdb
    except (ImportError, OSError) as error:
        raise RuntimeError(f"无法加载 DuckDB。请使用已有 DuckDB {DUCKDB_REQUIREMENT} 的 Python 环境。{error}") from error

    version = duckdb.__version__
    release = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)(?:\.post\d+)?(?:\+[a-zA-Z0-9.]+)?", version)
    if release is None or not (1, 2, 0) <= tuple(map(int, release.groups())) < (3, 0, 0):
        raise RuntimeError(f"当前 DuckDB {version}，Schema Probe 需要 DuckDB {DUCKDB_REQUIREMENT}。请切换 Python 环境。")
    return duckdb
