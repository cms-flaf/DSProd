"""Layered gridpack manifests and streaming tarball assembly.

This module uses only the Python standard library (with optional PyYAML when
available) so that both `RunProd` batch jobs and the standalone CLI tool
`run_tools/assemble_gridpack.py` can assemble split gridpacks with zero extra
dependencies.

Two manifest flavours share `schema: 1`:

1. **Store manifest** (`<gridpack-dir>/gridpack.yaml` in `DSProdGridpacks`):
   ```yaml
   schema: 1
   layers:
     - ../../_shared/base.tar.xz
     - ../_shared/base.tar.xz
     - overlay.tar.xz
   ```
   Paths are relative to the manifest's directory and must remain inside the
   store root.

2. **Staged manifest** (`<output>/gridpacks/<gridpack-name>/gridpack.yaml` on
   `fs_default`):
   ```yaml
   schema: 1
   layers:
     - path: _layers/7a1b2c3d4e5f6789_base.tar.xz
       sha256: 7a1b2c3d4e5f6789...
       size: 4443456
     - path: GluGlutoRadiontoHH_M-800/overlay.tar.xz
       sha256: fedcba9876543210...
       size: 438720
   ```
   Paths are relative to `<output>/gridpacks/` and carry exact `size` and
   `sha256` checksums verified on the worker before assembly.
"""

import copy
import dataclasses
import hashlib
import io
import os
import posixpath
import re
import tarfile
import tempfile
from typing import Optional

try:
    import yaml as _yaml
except ImportError:  # pragma: no cover - exercised when run with bare system python3
    _yaml = None

MANIFEST_SCHEMA = 1
MANIFEST_FILENAME = "gridpack.yaml"
TARBALL_FILENAME = "gridpack.tar.xz"
SHARED_LAYERS_DIR = "_layers"

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_ALLOWED_LAYER_KEYS = frozenset({"path", "sha256", "size"})


@dataclasses.dataclass(frozen=True)
class LayerSpec:
    """One ordered layer archive entry from a `gridpack.yaml` manifest."""

    path: str
    sha256: Optional[str] = None
    size: Optional[int] = None


@dataclasses.dataclass(frozen=True)
class GridpackManifest:
    """Parsed and validated contents of a `gridpack.yaml` manifest."""

    schema: int
    layers: "tuple[LayerSpec, ...]"
    staged: bool


def sha256sum(path, block_size=1 << 22):
    """Return the lowercase hexadecimal SHA-256 digest of `path`."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(block_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def verify_layer(path, expected_size=None, expected_sha256=None):
    """Verify `path` exists and matches any declared `expected_size` and `expected_sha256`."""
    if not os.path.isfile(path):
        raise FileNotFoundError(f"gridpack layer does not exist: {path}")
    if expected_size is not None:
        actual_size = os.path.getsize(path)
        if actual_size != expected_size:
            raise ValueError(
                f"gridpack layer {path}: size mismatch "
                f"(expected {expected_size} bytes, got {actual_size})"
            )
    if expected_sha256 is not None:
        actual_sha = sha256sum(path)
        if actual_sha != expected_sha256:
            raise ValueError(
                f"gridpack layer {path}: sha256 mismatch "
                f"(expected {expected_sha256}, got {actual_sha})"
            )


def normalize_rel_path(rel, allow_parent=False):
    """Normalize a relative POSIX path, refusing absolute or escaping paths.

    Returns the normalized path or `None` if invalid. When `allow_parent=True`,
    leading `../` segments are permitted (for store manifest entries resolved
    against their manifest directory); otherwise any `..` escape returns `None`.
    """
    if not isinstance(rel, str) or not rel:
        return None
    if any(ord(ch) < 32 for ch in rel):
        return None
    if "\\" in rel:
        return None
    if rel.startswith("/"):
        return None
    norm = posixpath.normpath(rel)
    if norm in (".", ".."):
        return None
    if not allow_parent and (norm == ".." or norm.startswith("../")):
        return None
    return norm


def _unquote_yaml_scalar(value):
    s = value.strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ("'", '"'):
        return s[1:-1]
    return s


def _strip_yaml_comment(line):
    in_quote = None
    for idx, ch in enumerate(line):
        if in_quote:
            if ch == in_quote:
                in_quote = None
        else:
            if ch in ("'", '"'):
                in_quote = ch
            elif ch == "#" and (idx == 0 or line[idx - 1].isspace()):
                return line[:idx].rstrip()
    return line.rstrip()


def _parse_manifest_yaml_stdlib(text, source):
    """Minimal strict YAML parser for `schema: 1` + `layers:` when PyYAML is unavailable."""
    data = {}
    layers = None
    in_layers = False
    current_dict = None
    for lineno, raw_line in enumerate(text.splitlines(), 1):
        line = _strip_yaml_comment(raw_line)
        if not line.strip():
            continue
        indent = len(line) - len(line.lstrip(" "))
        stripped = line.lstrip(" ")
        if indent == 0:
            current_dict = None
            in_layers = False
            if ":" not in stripped:
                raise ValueError(f"{source}:{lineno}: expected 'key: value'")
            key, val = stripped.split(":", 1)
            key = key.strip()
            val = val.strip()
            if key == "layers":
                if val:
                    raise ValueError(
                        f"{source}:{lineno}: expected block list under 'layers:'"
                    )
                layers = []
                data["layers"] = layers
                in_layers = True
            else:
                if val.isdigit():
                    data[key] = int(val)
                elif val.lower() in ("true", "false"):
                    data[key] = val.lower() == "true"
                else:
                    data[key] = _unquote_yaml_scalar(val)
        else:
            if not in_layers or layers is None:
                raise ValueError(f"{source}:{lineno}: unexpected indented line")
            if stripped.startswith("- "):
                item_text = stripped[2:].strip()
                if ":" in item_text and not (
                    item_text.startswith("'") or item_text.startswith('"')
                ):
                    k, v = item_text.split(":", 1)
                    k, v = k.strip(), v.strip()
                    current_dict = {
                        k: _parse_stdlib_scalar(k, v),
                    }
                    layers.append(current_dict)
                else:
                    current_dict = None
                    layers.append(_unquote_yaml_scalar(item_text))
            elif current_dict is not None and ":" in stripped:
                k, v = stripped.split(":", 1)
                k, v = k.strip(), v.strip()
                current_dict[k] = _parse_stdlib_scalar(k, v)
            else:
                raise ValueError(
                    f"{source}:{lineno}: invalid manifest syntax: {raw_line!r}"
                )
    return data


def _parse_stdlib_scalar(key, val):
    if key == "size":
        if val.lstrip("-").isdigit():
            return int(val)
        if val.lower() in ("true", "false"):
            return val.lower() == "true"
    return _unquote_yaml_scalar(val)


def load_manifest_bytes(raw, source="<manifest>"):
    """Parse and validate a `gridpack.yaml` byte payload."""
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"{source}: invalid UTF-8: {exc}") from exc

    if _yaml is not None:
        try:
            spec = _yaml.safe_load(text)
        except Exception as exc:
            raise ValueError(f"{source}: invalid YAML: {exc}") from exc
    else:
        spec = _parse_manifest_yaml_stdlib(text, source)

    if not isinstance(spec, dict):
        raise ValueError(f"{source}: manifest must be a YAML mapping")
    unknown_top = set(spec) - {"schema", "layers"}
    if unknown_top:
        raise ValueError(
            f"{source}: unexpected top-level key(s): {sorted(unknown_top)}"
        )

    schema = spec.get("schema")
    if type(schema) is not int or schema != MANIFEST_SCHEMA:
        raise ValueError(
            f"{source}: unsupported manifest schema {schema!r} "
            f"(expected {MANIFEST_SCHEMA})"
        )

    raw_layers = spec.get("layers")
    if not isinstance(raw_layers, list) or not raw_layers:
        raise ValueError(f"{source}: 'layers' must be a non-empty list")

    is_staged = isinstance(raw_layers[0], dict)
    layers = []
    for idx, item in enumerate(raw_layers):
        if is_staged:
            if not isinstance(item, dict):
                raise ValueError(
                    f"{source}: layers[{idx}] must be a mapping (cannot mix string and mapping entries)"
                )
            unknown_keys = set(item) - _ALLOWED_LAYER_KEYS
            if unknown_keys:
                raise ValueError(
                    f"{source}: layers[{idx}] has unknown key(s): {sorted(unknown_keys)}"
                )
            path = normalize_rel_path(item.get("path"), allow_parent=False)
            if path is None:
                raise ValueError(
                    f"{source}: layers[{idx}].path must be a clean relative path without '..': "
                    f"{item.get('path')!r}"
                )
            sha = item.get("sha256")
            if sha is not None and (
                not isinstance(sha, str) or not _SHA256_RE.match(sha)
            ):
                raise ValueError(
                    f"{source}: layers[{idx}].sha256 must be 64 lowercase hex chars: {sha!r}"
                )
            size = item.get("size")
            if size is not None and (type(size) is not int or size < 0):
                raise ValueError(
                    f"{source}: layers[{idx}].size must be a non-negative integer: {size!r}"
                )
            layers.append(LayerSpec(path=path, sha256=sha, size=size))
        else:
            if not isinstance(item, str):
                raise ValueError(
                    f"{source}: layers[{idx}] must be a string path (cannot mix string and mapping entries)"
                )
            path = normalize_rel_path(item, allow_parent=True)
            if path is None:
                raise ValueError(
                    f"{source}: layers[{idx}] is not a valid relative path: {item!r}"
                )
            layers.append(LayerSpec(path=path))

    return GridpackManifest(schema=schema, layers=tuple(layers), staged=is_staged)


def load_manifest(path):
    """Read, parse, and validate a `gridpack.yaml` file from disk."""
    with open(path, "rb") as f:
        return load_manifest_bytes(f.read(), source=path)


def dump_store_manifest(layer_paths):
    """Format a store-style `gridpack.yaml` string from relative layer paths."""
    if not layer_paths:
        raise ValueError("layer_paths must be non-empty")
    lines = [f"schema: {MANIFEST_SCHEMA}", "layers:"]
    for p in layer_paths:
        norm = normalize_rel_path(p, allow_parent=True)
        if norm is None:
            raise ValueError(f"invalid store layer path: {p!r}")
        lines.append(f"  - {norm}")
    return "\n".join(lines) + "\n"


def dump_staged_manifest(layers):
    """Format a staged `gridpack.yaml` string from `LayerSpec` or dict entries."""
    if not layers:
        raise ValueError("layers must be non-empty")
    lines = [f"schema: {MANIFEST_SCHEMA}", "layers:"]
    for item in layers:
        if isinstance(item, LayerSpec):
            path, sha, size = item.path, item.sha256, item.size
        else:
            path, sha, size = item["path"], item.get("sha256"), item.get("size")
        norm = normalize_rel_path(path, allow_parent=False)
        if norm is None:
            raise ValueError(f"invalid staged layer path: {path!r}")
        lines.append(f"  - path: {norm}")
        if sha is not None:
            if not isinstance(sha, str) or not _SHA256_RE.match(sha):
                raise ValueError(f"invalid sha256 for {norm}: {sha!r}")
            lines.append(f"    sha256: {sha}")
        if size is not None:
            if type(size) is not int or size < 0:
                raise ValueError(f"invalid size for {norm}: {size!r}")
            lines.append(f"    size: {size}")
    return "\n".join(lines) + "\n"


def staged_layer_rel(
    store_layer_rel, gridpack_name, sha256, is_shared, local_subpath=None
):
    """Path of a staged layer relative to `<output>/gridpacks/` on `fs_default`.

    Shared layers are content-addressed under `_layers/<sha256[:16]>_<basename>` so
    multiple gridpacks share one immutable remote copy and updates never race with
    in-flight jobs reading an earlier manifest. Point-local layers live under
    `<gridpack_name>/`.
    """
    if is_shared:
        if not sha256 or not _SHA256_RE.match(sha256):
            raise ValueError(f"shared layer requires valid sha256, got {sha256!r}")
        base = posixpath.basename(store_layer_rel)
        return posixpath.join(SHARED_LAYERS_DIR, f"{sha256[:16]}_{base}")
    sub = local_subpath or posixpath.basename(store_layer_rel)
    norm = normalize_rel_path(posixpath.join(gridpack_name, sub), allow_parent=False)
    if norm is None:
        raise ValueError(
            f"invalid local staged layer path for {gridpack_name!r}: {sub!r}"
        )
    return norm


def resolve_compression(dest, compression="auto"):
    """Resolve output compression mode (`'tar'`, `'gz'`, `'xz'`, `'bz2'`)."""
    if compression != "auto":
        if compression not in ("tar", "gz", "xz", "bz2"):
            raise ValueError(
                f"unsupported compression {compression!r}; expected one of auto, tar, gz, xz, bz2"
            )
        return compression
    lower = str(dest).lower()
    if lower.endswith((".tar.xz", ".txz")):
        return "xz"
    if lower.endswith((".tar.gz", ".tgz")):
        return "gz"
    if lower.endswith((".tar.bz2", ".tbz2")):
        return "bz2"
    if lower.endswith(".tar"):
        return "tar"
    raise ValueError(
        f"cannot infer archive compression from output path {dest!r}; "
        "use .tar.xz, .tar.gz, .tgz, .tar.bz2, or .tar (or pass --format)"
    )


def detect_archive_compression(path):
    """Detect the compression format (`'xz'`, `'gz'`, `'bz2'`, or `'tar'`) from magic bytes."""
    with open(path, "rb") as f:
        head = f.read(6)
    if head.startswith(b"\xfd7zXZ\x00"):
        return "xz"
    if head.startswith(b"\x1f\x8b"):
        return "gz"
    if head.startswith(b"BZh"):
        return "bz2"
    return "tar"


def _norm_tar_name(name):
    if not name:
        return ""
    norm = name.replace("\\", "/")
    if norm.startswith("/"):
        raise ValueError(f"unsafe tar archive member path: {name!r}")
    if ".." in norm.split("/"):
        raise ValueError(f"unsafe tar archive member path: {name!r}")
    norm = posixpath.normpath(norm)
    if norm in ("", "."):
        return ""
    if norm.startswith("/") or norm == ".." or norm.startswith("../"):
        raise ValueError(f"unsafe tar archive member path: {name!r}")
    return norm


def assemble_tarballs(layer_paths, dest, compression="auto", compresslevel=None):
    """Combine one or more ordered layer tarballs into a standalone gridpack archive at `dest`.

    Later layers take precedence over earlier layers on identically named members,
    preserving exact file permissions (such as `+x` on `runcmsgrid.sh`, `madevent`,
    and `pwhg_main`), symlinks, hardlinks, and timestamps. If a later layer replaces
    a directory (explicit or implicit) with a non-directory (or vice versa), shadowed
    entries from earlier layers are omitted. If a later layer overrides or removes the
    target of a surviving hardlink from an earlier layer, that hardlink is materialized
    as a regular file carrying its own layer's original bytes.

    Written atomically via a sibling temporary file in `dest`'s directory.
    """
    layer_paths = list(layer_paths)
    if not layer_paths:
        raise ValueError("assemble_tarballs requires at least one layer tarball")
    for lp in layer_paths:
        if not os.path.isfile(lp):
            raise FileNotFoundError(f"gridpack layer tarball does not exist: {lp}")

    comp = resolve_compression(dest, compression=compression)
    tar_mode = "w" if comp == "tar" else f"w:{comp}"
    open_kwargs = {}
    if compresslevel is not None:
        if comp == "tar":
            raise ValueError("compresslevel cannot be set for uncompressed .tar output")
        if comp == "xz":
            open_kwargs["preset"] = int(compresslevel)
        else:
            open_kwargs["compresslevel"] = int(compresslevel)

    # Pass 1: determine the winning (layer_idx, member_idx) for every normalized member path,
    # and record hardlink metadata + per-layer targets for safe materialization if needed.
    owner = {}
    owner_isdir = {}
    layer_file_targets = [{} for _ in layer_paths]
    hardlink_info = {}  # (layer_idx, mem_idx) -> (link_norm, target_mem_idx_or_None)

    for layer_idx, lp in enumerate(layer_paths):
        with tarfile.open(lp, "r:*") as tf:
            for mem_idx, member in enumerate(tf):
                norm = _norm_tar_name(member.name)
                if not norm:
                    continue
                is_dir = member.isdir()
                if member.isfile():
                    layer_file_targets[layer_idx][norm] = mem_idx
                elif member.islnk():
                    link_norm = _norm_tar_name(member.linkname)
                    if not link_norm:
                        raise ValueError(
                            f"invalid empty hardlink target {member.linkname!r} "
                            f"for {member.name!r} in {lp}"
                        )
                    target_idx = layer_file_targets[layer_idx].get(link_norm)
                    hardlink_info[(layer_idx, mem_idx)] = (link_norm, target_idx)
                    if target_idx is not None:
                        layer_file_targets[layer_idx][norm] = target_idx
                # If a later layer writes a non-directory at `norm`, drop any earlier children
                # under `norm/` (even when the earlier layer had no explicit DIRTYPE for `norm`).
                if not is_dir:
                    prefix = norm + "/"
                    for existing in [k for k in owner if k.startswith(prefix)]:
                        del owner[existing]
                        owner_isdir.pop(existing, None)
                # If a later layer adds a child under a path that was previously a non-directory,
                # drop that earlier non-directory so extraction can create the directory.
                parent = posixpath.dirname(norm)
                while parent:
                    if owner_isdir.get(parent) is False:
                        del owner[parent]
                        del owner_isdir[parent]
                    parent = posixpath.dirname(parent)
                owner[norm] = (layer_idx, mem_idx)
                owner_isdir[norm] = is_dir

    # Identify winning hardlinks whose target was overridden/removed in a later layer so Pass 2
    # can materialize them with their own layer's original bytes.
    materialize_hardlink = {}  # (layer_idx, mem_idx) -> target_mem_idx
    needed_targets_by_layer = [set() for _ in layer_paths]
    winning_keys = set(owner.values())
    for key, (link_norm, target_idx) in hardlink_info.items():
        if key not in winning_keys:
            continue
        layer_idx, mem_idx = key
        target_owner = owner.get(link_norm)
        if (
            target_owner is not None
            and target_owner[0] == layer_idx
            and target_owner[1] < mem_idx
        ):
            continue
        if target_idx is None:
            raise ValueError(
                f"dangling hardlink target {link_norm!r} in {layer_paths[layer_idx]}"
            )
        materialize_hardlink[key] = target_idx
        needed_targets_by_layer[layer_idx].add(target_idx)

    dest_abs = os.path.abspath(dest)
    dest_dir = os.path.dirname(dest_abs)
    os.makedirs(dest_dir, exist_ok=True)
    fd, tmp_dest = tempfile.mkstemp(
        prefix=".dsprod_assemble_", suffix=".tmp", dir=dest_dir
    )
    os.close(fd)
    try:
        with tarfile.open(tmp_dest, tar_mode, **open_kwargs) as out_tf:
            for layer_idx, lp in enumerate(layer_paths):
                need_buf = needed_targets_by_layer[layer_idx]
                buffered_targets = {}
                with tarfile.open(lp, "r:*") as in_tf:
                    for mem_idx, member in enumerate(in_tf):
                        norm = _norm_tar_name(member.name)
                        if not norm:
                            continue
                        key = (layer_idx, mem_idx)
                        is_winner = owner.get(norm) == key
                        if mem_idx in need_buf:
                            fileobj = in_tf.extractfile(member)
                            if fileobj is None:
                                raise ValueError(
                                    f"cannot read hardlink target {member.name!r} in {lp}"
                                )
                            buffered_targets[mem_idx] = fileobj.read()
                            if not is_winner:
                                continue
                        elif not is_winner:
                            continue

                        info = copy.copy(member)
                        # Drop stale PAX path/linkpath headers so `info.name`/`info.linkname`
                        # govern what tar writes (even for >100-char PAX members).
                        if member.pax_headers:
                            info.pax_headers = {
                                k: v
                                for k, v in member.pax_headers.items()
                                if k not in ("path", "linkpath")
                            }
                        info.name = norm
                        if key in materialize_hardlink:
                            data = buffered_targets[materialize_hardlink[key]]
                            info.type = tarfile.REGTYPE
                            info.linkname = ""
                            info.size = len(data)
                            out_tf.addfile(info, io.BytesIO(data))
                        elif info.islnk():
                            info.linkname = hardlink_info[key][0]
                            out_tf.addfile(info, None)
                        elif member.isfile():
                            if mem_idx in buffered_targets:
                                out_tf.addfile(
                                    info, io.BytesIO(buffered_targets[mem_idx])
                                )
                            else:
                                out_tf.addfile(info, in_tf.extractfile(member))
                        else:
                            out_tf.addfile(info, None)
        os.chmod(tmp_dest, 0o644)
        os.replace(tmp_dest, dest_abs)
    except Exception:
        if os.path.exists(tmp_dest):
            os.remove(tmp_dest)
        raise
    return dest_abs
