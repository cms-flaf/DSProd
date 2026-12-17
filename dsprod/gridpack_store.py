"""Access to the DSProdGridpacks store — the `gridpacks/` submodule.

The store is checked out **sparsely** (see `setup_gridpacks.sh`): the working tree holds only the
per-gridpack `README.md` provenance files and any small `gridpack.yaml` layer manifests, while all
`*.tar.xz` archives stay out of the working tree as Git-LFS pointers. A checkout therefore costs
only a few megabytes instead of the whole gridpack collection.

Each gridpack directory `<process>/<generator>/<comEnergy>/<pdf>/<production-mode>/<name>/` holds
either:

- a **split gridpack**: `gridpack.yaml` listing ordered layer archives (shared `_shared/` bases
  plus point-specific `overlay.tar.xz`), or
- a **monolithic gridpack**: a single self-contained `gridpack.tar.xz`.

Layers are materialized **on demand**, streamed straight from the Git-LFS server (`git cat-file
blob` piped through `git lfs smudge`) and verified against their LFS pointer `size` and `sha256`.
`ImportGridpack` stages split layers separately onto `fs_default` (deduplicating shared bases
under `_layers/`) so `RunProd` assembles the gridpack tarball on the fly on each worker; `fetch()`
also assembles a standalone tarball locally (used by `run_tools/assemble_gridpack.py`).
"""

import atexit
import dataclasses
import fnmatch
import hashlib
import os
import posixpath
import re
import shutil
import subprocess
import tempfile
import threading
from typing import Optional

from . import gridpack_assembly

_LFS_POINTER_PREFIX = b"version https://git-lfs"
MANIFEST_FILENAME = gridpack_assembly.MANIFEST_FILENAME
TARBALL_FILENAME = gridpack_assembly.TARBALL_FILENAME

#: per-process cache of verified raw shared layers, keyed by `(real_root, layer_rel, token)`
_layer_cache_lock = threading.Lock()
_layer_cache_dir = None
_layer_cache_pid = None
_layer_cache = {}


def _cleanup_layer_cache():
    global _layer_cache_dir, _layer_cache_pid
    if (
        _layer_cache_dir
        and _layer_cache_pid == os.getpid()
        and os.path.isdir(_layer_cache_dir)
    ):
        shutil.rmtree(_layer_cache_dir, ignore_errors=True)
    _layer_cache_dir = None
    _layer_cache_pid = None
    _layer_cache.clear()


atexit.register(_cleanup_layer_cache)


@dataclasses.dataclass(frozen=True)
class GridpackEntry:
    """Resolved representation of one gridpack tracked in `DSProdGridpacks`."""

    kind: str  # "split" or "monolithic"
    dir_rel: str
    manifest_rel: Optional[str]
    layers: "tuple[str, ...]"
    shared_layers: "tuple[str, ...]"
    local_layers: "tuple[str, ...]"

    @property
    def name(self):
        return posixpath.basename(self.dir_rel)


def store_root(ana_path=None):
    """Path of the gridpacks store inside a DSProd checkout."""
    return os.path.join(ana_path or os.environ["ANALYSIS_PATH"], "gridpacks")


def is_available(root):
    """Whether the store is checked out at all (it is absent on grid workers)."""
    return os.path.exists(os.path.join(root, ".git"))


def local_path(root, rel):
    """Where a gridpack file belongs in the store checkout (used when adding a new one)."""
    return os.path.join(root, rel)


def _normalize_rel(rel):
    """Normalize a store-relative path to clean POSIX form, or return None if invalid."""
    if not isinstance(rel, str):
        return None
    rel_posix = rel.replace(os.sep, "/")
    if not rel_posix or rel_posix.startswith("/"):
        return None
    norm = posixpath.normpath(rel_posix)
    if norm in (".", "..") or norm.startswith("../"):
        return None
    return norm


def gridpack_dir(rel):
    """Canonical gridpack directory path relative to the store root.

    Accepts a directory (`.../<name>`), a monolithic path (`.../<name>/gridpack.tar.xz`),
    or a manifest path (`.../<name>/gridpack.yaml`).
    """
    norm = _normalize_rel(rel)
    if norm is None:
        return None
    base = posixpath.basename(norm)
    if base in (TARBALL_FILENAME, MANIFEST_FILENAME):
        parent = posixpath.dirname(norm)
        return parent if parent else None
    return norm


def is_lfs_pointer(path):
    try:
        with open(path, "rb") as f:
            return f.read(len(_LFS_POINTER_PREFIX)) == _LFS_POINTER_PREFIX
    except OSError:
        return False


def _git(root, *args, extra=(), check=True):
    return subprocess.run(
        ["git", "-C", root, *extra, *args],
        capture_output=True,
        check=check,
    )


def _is_raw_tracked(root, rel_posix, tracked=None):
    if tracked is not None:
        return rel_posix in tracked
    if not is_available(root):
        return False
    try:
        out = _git(root, "ls-tree", "-r", "HEAD", "--", rel_posix).stdout
    except (subprocess.CalledProcessError, OSError):
        return False
    return bool(out.strip())


def tracked_paths(root):
    """Every path the store tracks, as a set.

    One listing instead of a `contains()` per path: a production grid asks about hundreds of
    gridpacks, and a `git ls-tree` per question costs more than the whole listing.
    """
    if not is_available(root):
        return set()
    try:
        out = _git(root, "ls-tree", "-r", "--name-only", "HEAD").stdout
    except (subprocess.CalledProcessError, OSError):
        return set()
    # `_git` does not decode, and a store path is a file name: utf-8, `surrogateescape` so an
    # undecodable byte cannot raise here
    return {
        line.strip().decode("utf-8", "surrogateescape")
        for line in out.splitlines()
        if line.strip()
    }


def _read_store_bytes(root, rel_posix):
    worktree = local_path(root, rel_posix)
    if os.path.isfile(worktree):
        with open(worktree, "rb") as f:
            return f.read()
    proc = _git(root, "cat-file", "blob", f"HEAD:{rel_posix}", check=False)
    if proc.returncode != 0:
        return None
    return proc.stdout


def resolve(root, rel, tracked=None):
    """Resolve `rel` (gridpack directory, `gridpack.tar.xz`, or `gridpack.yaml`) in `root`.

    Returns a `GridpackEntry` if tracked as either split or monolithic, or `None` if absent.
    Raises `ValueError` if a directory tracks both `gridpack.yaml` and `gridpack.tar.xz`, or
    if its `gridpack.yaml` is invalid or references a missing/escaping layer.
    """
    if tracked is None and not is_available(root):
        return None
    dir_rel = gridpack_dir(rel)
    if dir_rel is None:
        return None

    manifest_rel = posixpath.join(dir_rel, MANIFEST_FILENAME)
    tarball_rel = posixpath.join(dir_rel, TARBALL_FILENAME)
    has_manifest = _is_raw_tracked(root, manifest_rel, tracked=tracked)
    has_tarball = _is_raw_tracked(root, tarball_rel, tracked=tracked)

    if has_manifest and has_tarball:
        raise ValueError(
            f"ambiguous gridpack store entry {dir_rel!r}: tracks both "
            f"{MANIFEST_FILENAME} and {TARBALL_FILENAME}"
        )

    if has_manifest:
        raw = _read_store_bytes(root, manifest_rel)
        if raw is None:
            raise ValueError(
                f"cannot read tracked manifest {manifest_rel!r} from {root}"
            )
        manifest = gridpack_assembly.load_manifest_bytes(raw, source=manifest_rel)
        if manifest.staged:
            raise ValueError(
                f"{manifest_rel}: store manifests must list relative layer paths, "
                "not staged layer mappings"
            )
        resolved = []
        seen = set()
        for layer in manifest.layers:
            joined = posixpath.normpath(posixpath.join(dir_rel, layer.path))
            if (
                joined in (".", "..")
                or joined.startswith("../")
                or joined.startswith("/")
            ):
                raise ValueError(
                    f"{manifest_rel}: layer {layer.path!r} escapes the gridpack store root"
                )
            if joined in seen:
                raise ValueError(f"{manifest_rel}: duplicate layer path {joined!r}")
            if not _is_raw_tracked(root, joined, tracked=tracked):
                raise ValueError(
                    f"{manifest_rel}: layer {layer.path!r} (resolved to {joined!r}) "
                    "is not tracked in the gridpack store"
                )
            seen.add(joined)
            resolved.append(joined)
        dir_prefix = dir_rel + "/"
        shared = tuple(p for p in resolved if not p.startswith(dir_prefix))
        local = tuple(p for p in resolved if p.startswith(dir_prefix))
        return GridpackEntry(
            kind="split",
            dir_rel=dir_rel,
            manifest_rel=manifest_rel,
            layers=tuple(resolved),
            shared_layers=shared,
            local_layers=local,
        )

    if has_tarball:
        return GridpackEntry(
            kind="monolithic",
            dir_rel=dir_rel,
            manifest_rel=None,
            layers=(tarball_rel,),
            shared_layers=(),
            local_layers=(tarball_rel,),
        )

    return None


def contains(root, rel, tracked=None):
    """Whether the store tracks `rel` (as a split gridpack, monolithic gridpack, or raw file)."""
    if tracked is None and not is_available(root):
        return False
    norm = _normalize_rel(rel)
    if norm is None:
        return False
    if resolve(root, norm, tracked=tracked) is not None:
        return True
    return _is_raw_tracked(root, norm, tracked=tracked)


def list_gridpacks(root, pattern=None):
    """Return every `GridpackEntry` tracked in `root`, optionally filtered by a glob `pattern`."""
    tracked = tracked_paths(root)
    if not tracked:
        return []
    dirs = sorted(
        {
            posixpath.dirname(p)
            for p in tracked
            if posixpath.basename(p) in (MANIFEST_FILENAME, TARBALL_FILENAME)
            and posixpath.dirname(p)
        }
    )
    entries = []
    for d in dirs:
        if pattern and not (
            fnmatch.fnmatch(d, pattern)
            or fnmatch.fnmatch(posixpath.basename(d), pattern)
        ):
            continue
        entry = resolve(root, d, tracked=tracked)
        if entry is not None:
            entries.append(entry)
    return entries


def _pointer_info(root, rel):
    """(oid, size) of the LFS object behind `rel`, or None if it is not an LFS pointer."""
    rel_posix = _normalize_rel(rel)
    if rel_posix is None:
        return None
    try:
        blob = _git(root, "cat-file", "blob", f"HEAD:{rel_posix}").stdout
    except (subprocess.CalledProcessError, OSError):
        return None
    if not blob.startswith(_LFS_POINTER_PREFIX):
        return None
    text = blob.decode("utf-8", "replace")
    oid = re.search(r"^oid sha256:([0-9a-f]+)$", text, re.M)
    size = re.search(r"^size (\d+)$", text, re.M)
    return (oid.group(1), int(size.group(1))) if oid and size else None


def layer_info(root, rel):
    """Return `(sha256, size)` of tracked store file `rel` without downloading LFS payloads."""
    rel_posix = _normalize_rel(rel)
    if rel_posix is None:
        raise ValueError(f"invalid store relative path: {rel!r}")
    pointer = _pointer_info(root, rel_posix)
    if pointer is not None:
        return pointer
    worktree = local_path(root, rel_posix)
    if os.path.isfile(worktree) and not is_lfs_pointer(worktree):
        return gridpack_assembly.sha256sum(worktree), os.path.getsize(worktree)
    proc = _git(root, "cat-file", "blob", f"HEAD:{rel_posix}", check=False)
    if proc.returncode != 0:
        raise FileNotFoundError(f"store file {rel_posix!r} is not tracked in {root}")
    blob = proc.stdout
    return hashlib.sha256(blob).hexdigest(), len(blob)


sha256sum = gridpack_assembly.sha256sum


def fetch_raw(root, rel, dest):
    """Stream one tracked file `rel` from the store (or its local non-pointer copy) to `dest`.

    Verifies exact `size` and `sha256` against the LFS pointer (catching smudged pointers when
    the LFS server cannot be reached) and writes `dest` atomically.
    """
    rel_posix = _normalize_rel(rel)
    if rel_posix is None or not _is_raw_tracked(root, rel_posix):
        return False

    dest_abs = os.path.abspath(dest)
    dest_dir = os.path.dirname(dest_abs)
    os.makedirs(dest_dir, exist_ok=True)
    fd, tmp_dest = tempfile.mkstemp(
        prefix=".dsprod_fetch_", suffix=".tmp", dir=dest_dir
    )
    os.close(fd)
    try:
        pointer = _pointer_info(root, rel_posix)
        worktree = local_path(root, rel_posix)
        if os.path.isfile(worktree) and not is_lfs_pointer(worktree):
            if pointer is None or (
                os.path.getsize(worktree) == pointer[1]
                and sha256sum(worktree) == pointer[0]
            ):
                shutil.copy2(worktree, tmp_dest)
                os.chmod(tmp_dest, 0o644)
                os.replace(tmp_dest, dest_abs)
                return True

        if pointer is None:
            with open(tmp_dest, "wb") as out:
                proc = subprocess.run(
                    ["git", "-C", root, "cat-file", "blob", f"HEAD:{rel_posix}"],
                    stdout=out,
                    stderr=subprocess.PIPE,
                )
            if proc.returncode != 0:
                return False
            os.chmod(tmp_dest, 0o644)
            os.replace(tmp_dest, dest_abs)
            return True

        with open(tmp_dest, "wb") as out:
            blob = subprocess.Popen(
                ["git", "-C", root, "cat-file", "blob", f"HEAD:{rel_posix}"],
                stdout=subprocess.PIPE,
            )
            # the store disables LFS downloads globally; ask for this one object explicitly
            smudge = subprocess.Popen(
                ["git", "-C", root, "-c", "lfs.fetchexclude=", "lfs", "smudge"],
                stdin=blob.stdout,
                stdout=out,
            )
            blob.stdout.close()
            rc = smudge.wait()
            blob.wait()
        if rc != 0:
            return False

        oid, size = pointer
        if os.path.getsize(tmp_dest) != size or sha256sum(tmp_dest) != oid:
            # smudge passes the pointer through when the object cannot be downloaded
            return False
        os.chmod(tmp_dest, 0o644)
        os.replace(tmp_dest, dest_abs)
        return True
    except OSError:
        return False
    finally:
        if os.path.exists(tmp_dest):
            os.remove(tmp_dest)


def _get_cached_layer(root, layer_rel):
    """Fetch shared layer `layer_rel` once per process and return its verified local path."""
    global _layer_cache_dir, _layer_cache_pid
    layer_rel = _normalize_rel(layer_rel)
    if layer_rel is None:
        return None
    try:
        sha, size = layer_info(root, layer_rel)
    except (FileNotFoundError, ValueError):
        return None
    cache_key = (os.path.realpath(root), layer_rel, sha, size)
    with _layer_cache_lock:
        if _layer_cache_pid != os.getpid():
            _layer_cache_dir = None
            _layer_cache_pid = os.getpid()
            _layer_cache.clear()
        cached = _layer_cache.get(cache_key)
        if cached and os.path.isfile(cached):
            return cached
        if _layer_cache_dir is None:
            _layer_cache_dir = tempfile.mkdtemp(prefix="dsprod_gp_layers_")
            _layer_cache_pid = os.getpid()
        dest = os.path.join(
            _layer_cache_dir,
            f"{sha[:16]}_{posixpath.basename(layer_rel)}",
        )
        if not fetch_raw(root, layer_rel, dest):
            return None
        _layer_cache[cache_key] = dest
        return dest


def fetch(root, rel, dest, compression="auto", compresslevel=None):
    """Materialize a stored gridpack `rel` into a standalone tarball at `dest`.

    Handles both monolithic (`gridpack.tar.xz`) and split (`gridpack.yaml` + layers)
    gridpacks transparently. Shared layers are cached per process to avoid repeated LFS
    downloads when materializing multiple gridpacks from the same family. Returns True
    on success, False if absent or download failed.
    """
    entry = resolve(root, rel)
    if entry is None:
        # Backward compatibility: allow fetching a raw tracked file directly.
        if _is_raw_tracked(root, _normalize_rel(rel) or ""):
            return fetch_raw(root, rel, dest)
        return False

    comp = gridpack_assembly.resolve_compression(dest, compression=compression)

    if entry.kind == "monolithic":
        dest_abs = os.path.abspath(dest)
        dest_dir = os.path.dirname(dest_abs)
        os.makedirs(dest_dir, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix=".dsprod_gp_mono_", dir=dest_dir
        ) as tmp_dir:
            raw_dest = os.path.join(tmp_dir, TARBALL_FILENAME)
            if not fetch_raw(root, entry.layers[0], raw_dest):
                return False
            actual_comp = gridpack_assembly.detect_archive_compression(raw_dest)
            if compresslevel is None and actual_comp == comp:
                os.replace(raw_dest, dest_abs)
                return True
            gridpack_assembly.assemble_tarballs(
                [raw_dest],
                dest_abs,
                compression=comp,
                compresslevel=compresslevel,
            )
            return True

    shared_set = set(entry.shared_layers)
    with tempfile.TemporaryDirectory(prefix="dsprod_gp_parts_") as tmp_dir:
        local_paths = []
        for idx, layer_rel in enumerate(entry.layers):
            if layer_rel in shared_set:
                lp = _get_cached_layer(root, layer_rel)
                if lp is None:
                    return False
            else:
                lp = os.path.join(tmp_dir, f"{idx:02d}_{posixpath.basename(layer_rel)}")
                if not fetch_raw(root, layer_rel, lp):
                    return False
            local_paths.append(lp)
        gridpack_assembly.assemble_tarballs(
            local_paths,
            dest,
            compression=comp,
            compresslevel=compresslevel,
        )
    return True


def git_add_hint(root, rels):
    """Commands that add newly collected gridpacks to the store checkout.

    `--sparse` is required: the sparse checkout excludes `*.tar.xz`, and a plain `git add` skips
    such a path with only a hint.
    """
    paths = " ".join(f"'{os.path.dirname(rel)}'" for rel in sorted(set(rels)))
    return [
        f"git -C {root} add --sparse {paths}",
        f"git -C {root} commit -m 'add <describe the gridpacks>'",
        f"git -C {root} push",
    ]
