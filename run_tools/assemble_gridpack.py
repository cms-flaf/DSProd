#!/usr/bin/env python3
"""Assemble a standalone CMS gridpack tarball from split layers or the DSProdGridpacks store.

Works with plain system `python3` (no `source env.sh` required).

Examples:
    # Assemble directly from DSProdGridpacks (fetches sparse LFS layers on demand):
    ./run_tools/assemble_gridpack.py GluGlutoRadiontoHH_M-800
    ./run_tools/assemble_gridpack.py X_HH/MadGraph5_aMCatNLO/13p6TeV/NNPDF31_nnlo_as_0118_nf_4_mc_hessian/GluGlutoRadion/GluGlutoRadiontoHH_M-800 -o radion800.tar.xz

    # Assemble from a local or EOS-staged gridpack.yaml manifest:
    ./run_tools/assemble_gridpack.py /path/to/GluGluH_M-125/gridpack.yaml -o GluGluH_M-125.tar.xz

    # Assemble directly from explicit local layer tarballs (in application order):
    ./run_tools/assemble_gridpack.py --layers base.tar.xz mode_base.tar.xz overlay.tar.xz -o gridpack.tar.xz

    # List or inspect gridpacks in the store without downloading LFS payloads:
    ./run_tools/assemble_gridpack.py --list '*M-800*'
    ./run_tools/assemble_gridpack.py --info GluGluH_M-125
"""

import argparse
import os
import sys

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from dsprod import gridpack_assembly, gridpack_store  # noqa: E402


def _fmt_size(n_bytes):
    if n_bytes is None:
        return "unknown"
    size = float(n_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024.0 or unit == "GB":
            return f"{int(size)} B" if unit == "B" else f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{n_bytes} B"


def _default_store():
    env_ana = os.environ.get("ANALYSIS_PATH")
    if env_ana:
        cand = gridpack_store.store_root(env_ana)
        if gridpack_store.is_available(cand):
            return cand
    return gridpack_store.store_root(_REPO_ROOT)


_FORMAT_EXT = {
    "auto": ".tar.xz",
    "xz": ".tar.xz",
    "gz": ".tar.gz",
    "bz2": ".tar.bz2",
    "tar": ".tar",
}


def _default_output_name(gp_name, fmt):
    return f"{gp_name}{_FORMAT_EXT[fmt]}"


def _strip_store_prefix(target, store):
    """Strip an explicit path prefix pointing inside `store` so store-relative lookup works."""
    target_real = os.path.realpath(target)
    store_real = os.path.realpath(store)
    try:
        rel = os.path.relpath(target_real, store_real)
    except ValueError:
        rel = None
    if rel and not rel.startswith("..") and rel != ".":
        return rel.replace(os.sep, "/")
    norm = target.replace(os.sep, "/")
    while norm.startswith("./"):
        norm = norm[2:]
    if norm.startswith("gridpacks/"):
        return norm[len("gridpacks/") :]
    return norm


def _resolve_local_manifest(target, store):
    """If `target` is a local `gridpack.yaml` (or dir containing one) whose layers are local files,
    return `(manifest_path, manifest, [(local_path, LayerSpec), ...])`. Otherwise return `None`.
    """
    cand = None
    if (
        os.path.isfile(target)
        and os.path.basename(target) == gridpack_assembly.MANIFEST_FILENAME
    ):
        cand = os.path.abspath(target)
    elif os.path.isdir(target):
        m = os.path.join(os.path.abspath(target), gridpack_assembly.MANIFEST_FILENAME)
        if os.path.isfile(m):
            cand = m
    if cand is None:
        return None

    manifest = gridpack_assembly.load_manifest(cand)
    manifest_dir = os.path.dirname(cand)
    base_dir = os.path.dirname(manifest_dir) if manifest.staged else manifest_dir
    resolved = []
    all_real = True
    for layer in manifest.layers:
        lp = os.path.normpath(os.path.join(base_dir, layer.path))
        if not os.path.isfile(lp) or gridpack_store.is_lfs_pointer(lp):
            all_real = False
        resolved.append((lp, layer))

    if manifest.staged:
        missing = [lp for lp, _ in resolved if not os.path.isfile(lp)]
        if missing:
            raise FileNotFoundError(
                f"staged manifest {cand} references missing local layer(s): {missing}"
            )
        return cand, manifest, resolved

    if all_real:
        return cand, manifest, resolved

    # Unmaterialized store manifest inside a git checkout: delegate to the store LFS fetcher.
    if store and gridpack_store.is_available(store):
        try:
            rel = os.path.relpath(os.path.realpath(cand), os.path.realpath(store))
        except ValueError:
            rel = None
        if rel and not rel.startswith(".."):
            return None

    missing = [lp for lp, _ in resolved if not os.path.isfile(lp)]
    pointers = [
        lp
        for lp, _ in resolved
        if os.path.isfile(lp) and gridpack_store.is_lfs_pointer(lp)
    ]
    raise FileNotFoundError(
        f"manifest {cand} cannot be assembled locally "
        f"(missing={missing}, unsmudged LFS pointers={pointers}); "
        "pass --store <path-to-DSProdGridpacks> to fetch LFS layers on demand"
    )


def _is_bare_short_name(target):
    return (
        bool(target)
        and "/" not in target
        and os.sep not in target
        and not target.startswith(".")
    )


def _resolve_store_entry(target, store):
    if not gridpack_store.is_available(store):
        raise RuntimeError(
            f"gridpack store is not available at {store!r}; "
            "run ./setup_gridpacks.sh, pass --store, or pass a local gridpack.yaml / --layers"
        )
    rel = _strip_store_prefix(target, store)
    entry = gridpack_store.resolve(store, rel)
    if entry is not None:
        return entry
    # Allow a unique bare short gridpack name (e.g. `GluGlutoRadiontoHH_M-800`), never a
    # multi-segment or absolute path that failed exact lookup.
    if _is_bare_short_name(target):
        matches = [e for e in gridpack_store.list_gridpacks(store) if e.name == target]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            lines = "\n".join(f"  - {m.dir_rel}" for m in matches)
            raise ValueError(
                f"gridpack name {target!r} is ambiguous in {store}; pass one of:\n{lines}"
            )
    raise FileNotFoundError(f"gridpack {target!r} not found in store {store}")


def _cmd_list(store, pattern):
    if not gridpack_store.is_available(store):
        raise RuntimeError(f"gridpack store is not available at {store!r}")
    entries = gridpack_store.list_gridpacks(store, pattern=pattern)
    if not entries:
        print("No matching gridpacks found.")
        return 0
    info_cache = {}
    for entry in entries:
        total = 0
        for lp in entry.layers:
            if lp not in info_cache:
                info_cache[lp] = gridpack_store.layer_info(store, lp)
            total += info_cache[lp][1]
        tag = (
            f"split ({len(entry.layers)} layers)"
            if entry.kind == "split"
            else "monolithic"
        )
        print(f"{tag:18s}  {_fmt_size(total):>10s}  {entry.dir_rel}")
    return 0


def _cmd_info(target, store):
    local = _resolve_local_manifest(target, store)
    if local is not None:
        cand, manifest, resolved = local
        print(f"Manifest : {cand}")
        print(
            f"Kind     : {'staged' if manifest.staged else 'local'} split ({len(resolved)} layers)"
        )
        total = 0
        for idx, (lp, layer) in enumerate(resolved, 1):
            sz = layer.size if layer.size is not None else os.path.getsize(lp)
            sha = layer.sha256 or gridpack_assembly.sha256sum(lp)
            total += sz
            print(f"  [{idx}] {_fmt_size(sz):>10s}  {sha[:16]}  {lp}")
        print(f"Total    : {_fmt_size(total)}")
        return 0

    entry = _resolve_store_entry(target, store)
    shared_set = set(entry.shared_layers)
    print(f"Store    : {store}")
    print(f"Gridpack : {entry.dir_rel}")
    print(f"Kind     : {entry.kind} ({len(entry.layers)} layer(s))")
    total = 0
    for idx, lp in enumerate(entry.layers, 1):
        sha, sz = gridpack_store.layer_info(store, lp)
        total += sz
        role = "shared" if lp in shared_set else "local "
        print(f"  [{idx}] {role}  {_fmt_size(sz):>10s}  {sha[:16]}  {lp}")
    print(f"Total    : {_fmt_size(total)}")
    return 0


def _build_parser():
    p = argparse.ArgumentParser(
        description=(
            "Assemble a standalone CMS gridpack tarball from split layers, a local "
            "gridpack.yaml manifest, or the DSProdGridpacks store."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument(
        "target",
        nargs="?",
        help=(
            "Gridpack to assemble: a DSProdGridpacks path or unique short name "
            "(e.g. GluGlutoRadiontoHH_M-800), or a local gridpack.yaml / directory."
        ),
    )
    p.add_argument(
        "-o",
        "--output",
        help=(
            "Output tarball path (default: ./<gridpack-name>.tar.xz when assembling a "
            "target; required with --layers)."
        ),
    )
    p.add_argument(
        "--layers",
        nargs="+",
        metavar="TARBALL",
        help="Explicit local layer tarballs to merge in order (earlier -> later).",
    )
    p.add_argument(
        "--store",
        default=None,
        help="Path to the DSProdGridpacks checkout (default: <DSProd>/gridpacks).",
    )
    p.add_argument(
        "--format",
        choices=("auto", "xz", "gz", "bz2", "tar"),
        default="auto",
        help="Output archive compression (default: auto, inferred from output filename).",
    )
    p.add_argument(
        "--compress-level",
        type=int,
        default=None,
        help="Optional compression level (1-9 for gz/bz2, 0-9 preset for xz).",
    )
    p.add_argument(
        "--list",
        nargs="?",
        const="*",
        metavar="PATTERN",
        help="List tracked gridpacks in the store matching optional glob PATTERN and exit.",
    )
    p.add_argument(
        "--info",
        action="store_true",
        help="Inspect resolved layers, sizes, and SHA-256 checksums without assembling.",
    )
    p.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Suppress progress messages.",
    )
    return p


def main(argv=None):
    parser = _build_parser()
    args = parser.parse_args(argv)
    store = os.path.abspath(args.store) if args.store else _default_store()

    try:
        if args.list is not None:
            return _cmd_list(store, None if args.list == "*" else args.list)

        if args.layers:
            if args.target:
                parser.error("cannot pass both a positional target and --layers")
            if args.info:
                parser.error("--info cannot be combined with --layers")
            if not args.output:
                parser.error("-o/--output is required when using --layers")
            out = gridpack_assembly.assemble_tarballs(
                args.layers,
                args.output,
                compression=args.format,
                compresslevel=args.compress_level,
            )
            if not args.quiet:
                print(
                    f"Assembled {len(args.layers)} layer(s) -> {out} "
                    f"({_fmt_size(os.path.getsize(out))})"
                )
            return 0

        if not args.target:
            parser.error("provide a gridpack target, --layers, or --list")

        if args.info:
            return _cmd_info(args.target, store)

        local = _resolve_local_manifest(args.target, store)
        if local is not None:
            cand, manifest, resolved = local
            gp_name = os.path.basename(os.path.dirname(cand))
            dest = args.output or _default_output_name(gp_name, args.format)
            layer_paths = []
            for lp, layer in resolved:
                gridpack_assembly.verify_layer(
                    lp, expected_size=layer.size, expected_sha256=layer.sha256
                )
                layer_paths.append(lp)
            out = gridpack_assembly.assemble_tarballs(
                layer_paths,
                dest,
                compression=args.format,
                compresslevel=args.compress_level,
            )
            if not args.quiet:
                print(
                    f"Assembled {len(layer_paths)} layer(s) from {cand} -> {out} "
                    f"({_fmt_size(os.path.getsize(out))})"
                )
            return 0

        entry = _resolve_store_entry(args.target, store)
        dest = args.output or _default_output_name(entry.name, args.format)
        if not args.quiet:
            print(
                f"Fetching {entry.dir_rel} ({entry.kind}, {len(entry.layers)} layer(s))..."
            )
        ok = gridpack_store.fetch(
            store,
            entry.dir_rel,
            dest,
            compression=args.format,
            compresslevel=args.compress_level,
        )
        if not ok:
            raise RuntimeError(
                f"failed to fetch {entry.dir_rel} from {store} "
                "(check GitLab SSH/LFS access)"
            )
        if not args.quiet:
            print(f"Wrote {os.path.abspath(dest)} ({_fmt_size(os.path.getsize(dest))})")
        return 0
    except (ValueError, FileNotFoundError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
