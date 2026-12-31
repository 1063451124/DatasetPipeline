"""Standalone installer embedded verbatim by build_standalone_deploy."""

import base64
from contextlib import contextmanager
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import zipfile


_VERIFY = """
import importlib, json, sys
from pathlib import Path
root = Path(sys.argv[1]).resolve()
sys.path[:0] = [str(root), sys.argv[3]]  # unchanged packages during a subset update
versions = {}
for name in json.loads(sys.argv[2]):
    mod = importlib.import_module(name)
    expected = root / name / '__init__.py'
    if not getattr(mod, '__file__', None) or Path(mod.__file__).resolve() != expected:
        raise ImportError(f'{name} was not loaded from {expected}')
    versions[name] = str(getattr(mod, '__version__', 'ok'))
print(json.dumps(versions, sort_keys=True))
"""


def _verify(root, packages, installed):
    output = subprocess.check_output(
        [sys.executable, "-I", "-B", "-c", _VERIFY, str(root), json.dumps(packages), str(installed)], text=True
    )
    return json.loads(output.splitlines()[-1])


def _stage(archive, release, packages):
    names = set(packages)
    if not names or not all(name.isidentifier() for name in names):
        raise ValueError("Invalid managed packages")
    for info in archive.infolist():
        path = Path(info.filename)
        if (not path.parts or path.is_absolute() or ".." in path.parts
                or "\\" in info.filename or ":" in info.filename
                or not (path == Path("pyproject.toml") or
                        (path.parts[0] in packages and len(path.parts) > 1 and path.suffix == ".py"))):
            raise ValueError("Unexpected archive member")
        target = release / path
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb") as stream:
            stream.write(archive.read(info))
    for name in packages:
        if not (release / name / "__init__.py").is_file():
            raise ValueError(f"Missing package {name}")
    if (release / "pyproject.toml").exists():
        names.add("pyproject.toml")
    return names


def _keep_data(src, dst):
    """Carry user files forward without following or overwriting symlinks."""
    for path in src.iterdir():
        if path.name == "__pycache__" or path.suffix in {".py", ".pyc"}:
            continue
        target = dst / path.name
        if path.is_symlink():
            target.symlink_to(os.readlink(path))
        elif path.is_dir():
            target.mkdir(exist_ok=True)
            _keep_data(path, target)
        elif path.is_file():
            shutil.copy2(path, target)
        else:
            raise ValueError(f"Unsupported package entry {path.name}")


def _exchange(directory, link):
    """Migrate a pre-existing Linux package without a missing-directory interval."""
    import ctypes

    libc = ctypes.CDLL(None, use_errno=True)
    # renameat2(AT_FDCWD, a, AT_FDCWD, b, RENAME_EXCHANGE)
    if libc.renameat2(-100, os.fsencode(directory), -100, os.fsencode(link), 2):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


def _publish(root, store, release, names):
    """Use stable public links. Switch all package versions with one rename."""
    current = store / "current"
    if not current.is_symlink():
        previous = Path(tempfile.mkdtemp(dir=store, prefix="original-"))
        current.symlink_to(previous.name)
    previous = current.resolve(strict=True)
    if previous.parent != store or not previous.is_dir():
        raise ValueError("Unexpected deployment pointer")

    # A partial package release must not orphan the other public links.
    for item in previous.iterdir():
        if item.name not in names:
            existing = item.resolve(strict=True)
            if not existing.is_relative_to(store):
                raise ValueError("Unexpected previous package")
            (release / item.name).symlink_to(os.path.relpath(existing, release))
    for name in sorted(names):
        public = root / name
        target = Path(store.name) / "current" / name
        if public.is_symlink():
            if os.readlink(public) != str(target):
                raise ValueError(f"Unmanaged symlink: {name}")
            continue
        if public.exists():
            if public.is_dir() != (release / name).is_dir():
                raise ValueError(f"Unexpected path type: {name}")
            # The temporary link is relative to its FINAL location. After the
            # exchange it resolves to the original directory until publication.
            slot = previous / name
            if slot.is_symlink() and os.readlink(slot) == str(target):
                # Restart after interruption between staging a link and exchange.
                slot.unlink()
            slot.symlink_to(target)
            try:
                _exchange(public, slot)
            except BaseException:
                if slot.is_symlink():
                    slot.unlink()
                raise
        else:
            public.symlink_to(target)

    pointer = store / (release.name + ".next")
    pointer.symlink_to(release.name)
    try:
        os.replace(pointer, current)
    finally:
        pointer.unlink(missing_ok=True)


@contextmanager
def _deploy_lock(store):
    with (store / "lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt

            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _publish_windows(root, store, release, names):
    """Windows hosts without symlink privileges use staged directory rollback."""
    backup = Path(tempfile.mkdtemp(dir=store, prefix="original-"))
    moved = []
    try:
        for name in sorted(names):
            target = root / name
            if target.exists():
                os.replace(target, backup / name)
            moved.append(name)
            os.replace(release / name, target)
    except BaseException:
        for name in reversed(moved):
            if (root / name).exists():
                os.replace(root / name, release / name)
            if (backup / name).exists():
                os.replace(backup / name, root / name)
        raise
    release.rmdir()


def _install(root, archive, packages):
    root.mkdir(parents=True, exist_ok=True)
    store = root / ".dataset-pipeline"
    if store.is_symlink():
        raise ValueError("Unexpected deployment store symlink")
    store.mkdir(exist_ok=True)
    with _deploy_lock(store):
        release = Path(tempfile.mkdtemp(dir=store, prefix="release-"))
        try:
            names = _stage(archive, release, packages)
            for name in packages:
                src = root / name
                if src.is_symlink():
                    expected = Path(store.name) / "current" / name
                    if os.readlink(src) != str(expected) or not src.resolve().is_relative_to(store):
                        raise ValueError(f"Unmanaged symlink: {name}")
                if src.is_dir():
                    _keep_data(src, release / name)
            versions = _verify(release, packages, root)
            publish = _publish_windows if os.name == "nt" else _publish
            publish(root, store, release, names)
        except BaseException:
            if release.exists() and (store / "current").resolve() != release:
                shutil.rmtree(release)
            raise
    return versions


def install(destination, expected, packages, payload):
    raw = base64.b64decode("".join(payload.split()), validate=True)
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("Payload SHA-256 mismatch")
    root = Path(destination).expanduser().resolve()
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        versions = _install(root, archive, json.loads(packages))
    print(f"DEPLOY_TARGET={root}")
    print(f"DEPLOY_PACKAGES={json.dumps(versions, sort_keys=True)}")
    print(f"DEPLOY_OK sha256={expected}")
