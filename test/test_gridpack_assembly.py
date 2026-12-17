#!/usr/bin/env python3
"""Unit tests for layered split gridpacks, on-the-fly worker assembly, and CLI tooling."""

import contextlib
import io
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

dsprod_repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if dsprod_repo not in sys.path:
    sys.path.insert(0, dsprod_repo)

os.environ["ANALYSIS_PATH"] = dsprod_repo

import law  # noqa: E402

from dsprod import gridpack_assembly, gridpack_store, tasks  # noqa: E402


def _make_tarball(path, entries, mode="w:xz"):
    """Build a test tarball from `{name: spec}` entries.

    `spec` is either:
      - `bytes` (regular file, mode 0o644)
      - `(bytes, mode_int)` (regular file with explicit mode, e.g. 0o755)
      - `("symlink", target)`
      - `("hardlink", target)`
      - `("dir", None)`
    """
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with tarfile.open(path, mode) as tf:
        for name, spec in entries.items():
            info = tarfile.TarInfo(name=name)
            if isinstance(spec, bytes):
                info.size = len(spec)
                info.mode = 0o644
                tf.addfile(info, io.BytesIO(spec))
            elif isinstance(spec, tuple) and isinstance(spec[0], bytes):
                data, perm = spec
                info.size = len(data)
                info.mode = perm
                tf.addfile(info, io.BytesIO(data))
            elif isinstance(spec, tuple) and spec[0] == "symlink":
                info.type = tarfile.SYMTYPE
                info.linkname = spec[1]
                tf.addfile(info)
            elif isinstance(spec, tuple) and spec[0] == "hardlink":
                info.type = tarfile.LNKTYPE
                info.linkname = spec[1]
                tf.addfile(info)
            elif isinstance(spec, tuple) and spec[0] == "dir":
                info.type = tarfile.DIRTYPE
                info.mode = 0o755
                tf.addfile(info)
            else:
                raise TypeError(f"unsupported test entry spec: {spec!r}")


def _read_tar_contents(path):
    """Return `{name: (type, mode, data_or_linkname)}` for every member in `path`."""
    out = {}
    with tarfile.open(path, "r:*") as tf:
        for m in tf.getmembers():
            if m.isfile():
                val = tf.extractfile(m).read()
            elif m.issym() or m.islnk():
                val = m.linkname
            else:
                val = None
            out[m.name] = (m.type, m.mode, val)
    return out


class TestManifestAndAssembly(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="test_gp_asm_")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

    def test_store_and_staged_manifest_roundtrip_both_parsers(self):
        store_text = gridpack_assembly.dump_store_manifest(
            ["../../_shared/base.tar.xz", "../_shared/base.tar.xz", "overlay.tar.xz"]
        )
        sha_a = "a" * 64
        sha_b = "b" * 64
        staged_text = gridpack_assembly.dump_staged_manifest(
            [
                gridpack_assembly.LayerSpec(
                    path=f"_layers/{sha_a[:16]}_base.tar.xz", sha256=sha_a, size=1024
                ),
                gridpack_assembly.LayerSpec(
                    path="MyPack/overlay.tar.xz", sha256=sha_b, size=512
                ),
            ]
        )
        for use_pyyaml in (True, False):
            with self.subTest(use_pyyaml=use_pyyaml):
                patch_ctx = (
                    contextlib.nullcontext()
                    if use_pyyaml
                    else mock.patch.object(gridpack_assembly, "_yaml", None)
                )
                with patch_ctx:
                    sm = gridpack_assembly.load_manifest_bytes(store_text.encode())
                    self.assertEqual(sm.schema, 1)
                    self.assertFalse(sm.staged)
                    self.assertEqual(
                        [layer.path for layer in sm.layers],
                        [
                            "../../_shared/base.tar.xz",
                            "../_shared/base.tar.xz",
                            "overlay.tar.xz",
                        ],
                    )

                    st = gridpack_assembly.load_manifest_bytes(staged_text.encode())
                    self.assertEqual(st.schema, 1)
                    self.assertTrue(st.staged)
                    self.assertEqual(len(st.layers), 2)
                    self.assertEqual(st.layers[0].sha256, sha_a)
                    self.assertEqual(st.layers[0].size, 1024)
                    self.assertEqual(st.layers[1].path, "MyPack/overlay.tar.xz")

    def test_manifest_validation_rejects_bad_inputs(self):
        bad_payloads = [
            b"schema: 2\nlayers:\n  - a.tar.xz\n",
            b"schema: true\nlayers:\n  - a.tar.xz\n",
            b"schema: 1\nlayers: []\n",
            b"schema: 1\nextra: 1\nlayers:\n  - a.tar.xz\n",
            b"schema: 1\nlayers:\n  - /abs/path.tar.xz\n",
            b"schema: 1\nlayers:\n  - path: ../escape.tar.xz\n",
            b"schema: 1\nlayers:\n  - path: a.tar.xz\n    sha256: nothex\n",
            b"schema: 1\nlayers:\n  - path: a.tar.xz\n    size: -5\n",
            b"schema: 1\nlayers:\n  - path: a.tar.xz\n    bogus: 1\n",
            b"schema: 1\nlayers:\n  - a.tar.xz\n  - path: b.tar.xz\n",
            b"schema: 1\nlayers:\n  - a.tar.xz\nextra: 1\n  - b.tar.xz\n",
        ]
        for use_pyyaml in (True, False):
            patch_ctx = (
                contextlib.nullcontext()
                if use_pyyaml
                else mock.patch.object(gridpack_assembly, "_yaml", None)
            )
            with patch_ctx:
                for raw in bad_payloads:
                    with self.subTest(use_pyyaml=use_pyyaml, raw=raw):
                        with self.assertRaises(ValueError):
                            gridpack_assembly.load_manifest_bytes(raw)
        # Control characters including newlines are refused by normalize_rel_path
        self.assertIsNone(gridpack_assembly.normalize_rel_path("a\nb.tar.xz"))
        self.assertIsNone(gridpack_assembly.normalize_rel_path("a\rb.tar.xz"))

    def test_assemble_three_layers_precedence_modes_links_and_formats(self):
        l1 = os.path.join(self.tmp, "l1.tar.xz")
        l2 = os.path.join(self.tmp, "l2.tar.xz")
        l3 = os.path.join(self.tmp, "l3.tar.xz")
        _make_tarball(
            l1,
            {
                "./runcmsgrid.sh": (b"#!/bin/sh\necho base\n", 0o755),
                "./common.txt": b"from-l1",
                "./override.txt": b"v1",
                "./link_to_common": ("symlink", "common.txt"),
                "./hard_common": ("hardlink", "./common.txt"),
                "./old_dir": ("dir", None),
                "./old_dir/stale.txt": b"stale",
                "./was_file": b"old-file",
            },
        )
        _make_tarball(
            l2,
            {
                "override.txt": b"v2",
                "mode_only.dat": b"mode-data",
                "old_dir": b"replaced-with-file",
            },
        )
        _make_tarball(
            l3,
            {
                "./override.txt": b"v3",
                "./madevent": (b"ELF-mass-800", 0o755),
                "./was_file/nested.txt": b"now-in-dir",
            },
        )

        for ext in (".tar", ".tar.gz", ".tgz", ".tar.xz"):
            out = os.path.join(self.tmp, f"assembled{ext}")
            gridpack_assembly.assemble_tarballs([l1, l2, l3], out)
            members = _read_tar_contents(out)
            self.assertEqual(members["runcmsgrid.sh"][1] & 0o777, 0o755)
            self.assertEqual(members["madevent"][1] & 0o777, 0o755)
            self.assertEqual(members["override.txt"][2], b"v3")
            self.assertEqual(members["mode_only.dat"][2], b"mode-data")
            self.assertEqual(members["link_to_common"][0], tarfile.SYMTYPE)
            self.assertEqual(members["link_to_common"][2], "common.txt")
            self.assertEqual(members["hard_common"][0], tarfile.LNKTYPE)
            self.assertEqual(members["hard_common"][2], "common.txt")
            self.assertEqual(members["old_dir"][2], b"replaced-with-file")
            self.assertNotIn("old_dir/stale.txt", members)
            self.assertNotIn("was_file", members)
            self.assertEqual(members["was_file/nested.txt"][2], b"now-in-dir")

    def test_tar_edge_cases_and_real_tar_xaf_extraction(self):
        """Covers all 4 tar edge cases: PAX >100-char `./` paths, overridden hardlink targets,
        implicit directories replaced by files, and interior `.` / `//` normalization.
        """
        l1 = os.path.join(self.tmp, "edge1.tar.xz")
        l2 = os.path.join(self.tmp, "edge2.tar.xz")
        long_rel = "very_long_dir_" + ("a" * 50) + "/" + ("b" * 55) + "/file.dat"
        self.assertGreater(len(long_rel), 100)
        _make_tarball(
            l1,
            {
                "./" + long_rel: b"long-v1",
                "target.txt": b"from-l1",
                "hard_alias.txt": ("hardlink", "target.txt"),
                # No explicit DIRTYPE for `imp_dir`!
                "imp_dir/child.txt": b"stale-child",
                "sub/./nested//item.txt": b"old-interior",
            },
        )
        _make_tarball(
            l2,
            {
                long_rel: b"long-v2",
                "target.txt": b"from-l2",
                "imp_dir": b"now-a-file",
                "sub/nested/item.txt": b"new-interior",
            },
        )
        out = os.path.join(self.tmp, "edge_out.tar")
        gridpack_assembly.assemble_tarballs([l1, l2], out)
        # Verify real GNU `tar -xaf` extraction succeeds (rc=0) and produces exact contents
        ext_dir = os.path.join(self.tmp, "edge_extract")
        os.makedirs(ext_dir)
        subprocess.run(["tar", "-xaf", out, "-C", ext_dir], check=True)

        def read_bytes(rel):
            with open(os.path.join(ext_dir, rel), "rb") as f:
                return f.read()

        self.assertEqual(read_bytes(long_rel), b"long-v2")
        self.assertEqual(read_bytes("target.txt"), b"from-l2")
        # Hardlink preserved layer 0's original bytes instead of breaking or aliasing layer 1
        self.assertEqual(read_bytes("hard_alias.txt"), b"from-l1")
        self.assertEqual(read_bytes("imp_dir"), b"now-a-file")
        self.assertEqual(read_bytes("sub/nested/item.txt"), b"new-interior")
        # No duplicate `./` PAX entry left behind
        with tarfile.open(out, "r:") as tf:
            names = [m.name for m in tf.getmembers()]
        self.assertEqual(names.count(long_rel), 1)
        self.assertNotIn("./" + long_rel, names)
        self.assertEqual(names.count("sub/nested/item.txt"), 1)

    def test_unsafe_tar_member_path_is_refused(self):
        bad = os.path.join(self.tmp, "bad.tar")
        _make_tarball(bad, {"../escape.txt": b"nope"}, mode="w")
        with self.assertRaisesRegex(ValueError, "unsafe tar archive member"):
            gridpack_assembly.assemble_tarballs(
                [bad], os.path.join(self.tmp, "out.tar")
            )

    def test_verify_layer_checks_size_and_sha256(self):
        p = os.path.join(self.tmp, "layer.tar.xz")
        with open(p, "wb") as f:
            f.write(b"payload-bytes")
        sha = gridpack_assembly.sha256sum(p)
        gridpack_assembly.verify_layer(p, expected_size=13, expected_sha256=sha)
        with self.assertRaisesRegex(ValueError, "size mismatch"):
            gridpack_assembly.verify_layer(p, expected_size=99, expected_sha256=sha)
        with self.assertRaisesRegex(ValueError, "sha256 mismatch"):
            gridpack_assembly.verify_layer(
                p, expected_size=13, expected_sha256="0" * 64
            )


class TestStoreAndTasks(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="test_gp_store_")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.addCleanup(gridpack_store._cleanup_layer_cache)
        gridpack_store._cleanup_layer_cache()
        self.store = self._build_fake_store()

    def _git(self, *args):
        subprocess.run(
            ["git", "-C", self.store, *args], check=True, capture_output=True
        )

    def _build_fake_store(self):
        repo = os.path.join(self.tmp, "store")
        os.makedirs(repo)
        self.store = repo
        self._git("init")
        self._git("config", "user.email", "test@example.com")
        self._git("config", "user.name", "Test")

        # 3-layer split family: X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/{Pack1,Pack2}
        pdf_dir = "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A"
        _make_tarball(
            os.path.join(repo, pdf_dir, "_shared/base.tar.xz"),
            {"runcmsgrid.sh": (b"#!/bin/sh\necho xhh\n", 0o755), "base.txt": b"common"},
        )
        _make_tarball(
            os.path.join(repo, pdf_dir, "ModeA/_shared/base.tar.xz"),
            {"mode.txt": b"modeA"},
        )
        for pack, mass in (("Pack_M-250", b"250"), ("Pack_M-800", b"800")):
            pdir = os.path.join(repo, pdf_dir, "ModeA", pack)
            _make_tarball(os.path.join(pdir, "overlay.tar.xz"), {"mass.txt": mass})
            with open(os.path.join(pdir, "gridpack.yaml"), "w") as f:
                f.write(
                    gridpack_assembly.dump_store_manifest(
                        [
                            "../../_shared/base.tar.xz",
                            "../_shared/base.tar.xz",
                            "overlay.tar.xz",
                        ]
                    )
                )

        # Monolithic gridpack: H/Powheg/13p6TeV/PDF_B/GluGluH/GluGluH_M-125
        mono_dir = os.path.join(repo, "H/Powheg/13p6TeV/PDF_B/GluGluH/GluGluH_M-125")
        _make_tarball(
            os.path.join(mono_dir, "gridpack.tar.xz"),
            {"runcmsgrid.sh": (b"#!/bin/sh\necho h\n", 0o755), "hmass.txt": b"125"},
        )

        self._git("add", ".")
        self._git("commit", "-m", "init fake store")
        return repo

    def test_resolve_contains_list_and_cached_fetch(self):
        p250 = "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Pack_M-250/gridpack.tar.xz"
        p800 = "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Pack_M-800"
        mono = "H/Powheg/13p6TeV/PDF_B/GluGluH/GluGluH_M-125/gridpack.tar.xz"

        e250 = gridpack_store.resolve(self.store, p250)
        self.assertIsNotNone(e250)
        self.assertEqual(e250.kind, "split")
        self.assertEqual(len(e250.layers), 3)
        self.assertEqual(len(e250.shared_layers), 2)
        self.assertEqual(len(e250.local_layers), 1)
        self.assertTrue(gridpack_store.contains(self.store, p250))

        emono = gridpack_store.resolve(self.store, mono)
        self.assertIsNotNone(emono)
        self.assertEqual(emono.kind, "monolithic")
        self.assertEqual(emono.shared_layers, ())
        self.assertEqual(len(gridpack_store.list_gridpacks(self.store)), 3)
        self.assertEqual(
            len(gridpack_store.list_gridpacks(self.store, pattern="*Pack_M-*")), 2
        )

        # Shared layers are fetched once across Pack_M-250 and Pack_M-800
        calls = []
        real_fetch_raw = gridpack_store.fetch_raw

        def spy(root, rel, dest):
            calls.append(rel)
            return real_fetch_raw(root, rel, dest)

        out250 = os.path.join(self.tmp, "p250.tar.xz")
        out800 = os.path.join(self.tmp, "p800.tar.xz")
        outm = os.path.join(self.tmp, "mono.tar.xz")
        with mock.patch.object(gridpack_store, "fetch_raw", side_effect=spy):
            self.assertTrue(gridpack_store.fetch(self.store, p250, out250))
            self.assertTrue(gridpack_store.fetch(self.store, p800, out800))
            self.assertTrue(gridpack_store.fetch(self.store, mono, outm))

        self.assertEqual(
            calls.count("X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/_shared/base.tar.xz"), 1
        )
        self.assertEqual(
            calls.count(
                "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/_shared/base.tar.xz"
            ),
            1,
        )
        self.assertEqual(_read_tar_contents(out250)["mass.txt"][2], b"250")
        self.assertEqual(_read_tar_contents(out800)["mass.txt"][2], b"800")
        self.assertEqual(_read_tar_contents(out250)["mode.txt"][2], b"modeA")
        self.assertEqual(_read_tar_contents(outm)["hmass.txt"][2], b"125")

        # Monolithic fetch honors requested output format & rejects invalid extensions
        outm_tar = os.path.join(self.tmp, "mono.tar")
        outm_gz = os.path.join(self.tmp, "mono.tar.gz")
        self.assertTrue(gridpack_store.fetch(self.store, mono, outm_tar))
        self.assertTrue(gridpack_store.fetch(self.store, mono, outm_gz))
        self.assertEqual(gridpack_assembly.detect_archive_compression(outm_tar), "tar")
        self.assertEqual(gridpack_assembly.detect_archive_compression(outm_gz), "gz")
        self.assertEqual(_read_tar_contents(outm_tar)["hmass.txt"][2], b"125")
        self.assertEqual(_read_tar_contents(outm_gz)["hmass.txt"][2], b"125")
        with self.assertRaisesRegex(ValueError, "cannot infer archive compression"):
            gridpack_store.fetch(self.store, mono, os.path.join(self.tmp, "mono.zip"))

    def test_ambiguous_or_broken_store_entries_raise(self):
        # Ambiguous: both gridpack.yaml and gridpack.tar.xz
        pdir = os.path.join(
            self.store, "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Pack_M-250"
        )
        _make_tarball(os.path.join(pdir, "gridpack.tar.xz"), {"a": b"1"})
        self._git("add", ".")
        self._git("commit", "-m", "make ambiguous")
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            gridpack_store.resolve(
                self.store,
                "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Pack_M-250",
            )

    def test_missing_layer_or_escape_in_store_manifest_raises(self):
        bad_dir = os.path.join(
            self.store, "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Bad"
        )
        os.makedirs(bad_dir)
        with open(os.path.join(bad_dir, "gridpack.yaml"), "w") as f:
            f.write("schema: 1\nlayers:\n  - missing.tar.xz\n")
        self._git("add", ".")
        self._git("commit", "-m", "add broken manifest")
        with self.assertRaisesRegex(ValueError, "not tracked"):
            gridpack_store.resolve(
                self.store, "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Bad"
            )

        with open(os.path.join(bad_dir, "gridpack.yaml"), "w") as f:
            f.write("schema: 1\nlayers:\n  - ../../../../../../../etc/passwd\n")
        self._git("add", ".")
        self._git("commit", "-m", "add escaping manifest")
        with self.assertRaisesRegex(ValueError, "escapes"):
            gridpack_store.resolve(
                self.store, "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Bad"
            )

    def test_target_collection_threshold_half_is_or_semantics(self):
        m = law.LocalFileTarget(os.path.join(self.tmp, "gridpack.yaml"))
        t = law.LocalFileTarget(os.path.join(self.tmp, "gridpack.tar.xz"))
        col = law.TargetCollection({"manifest": m, "tarball": t}, threshold=0.5)
        self.assertFalse(col.exists())

        t.touch()
        self.assertTrue(col.exists())
        t.remove()
        self.assertFalse(col.exists())

        m.touch()
        with mock.patch.object(
            t, "exists", side_effect=AssertionError("should short-circuit")
        ):
            self.assertTrue(col.exists())

    def test_import_and_worker_on_the_fly_assembly_end_to_end(self):
        """Simulate ImportGridpack staging split layers onto fs_default and RunProd assembling
        on the fly on a worker (without `gridpacks/` available)."""
        eos_root = os.path.join(self.tmp, "fake_eos")
        os.makedirs(eos_root)

        class FakeImport(tasks.ImportGridpack):
            branch_data = None

        def make_fake_import(gp_name, store_rel):
            obj = object.__new__(FakeImport)
            obj.store_root = lambda: self.store
            obj.gridpack_rel = lambda: store_rel
            obj.prod_storage_name = lambda: "ProdOut"
            obj.remote_target = lambda *parts: law.LocalFileTarget(
                os.path.join(eos_root, *parts)
            )
            obj.process = mock.Mock()
            obj.process.gridpack_name.return_value = gp_name
            obj.branch_data = mock.Mock()
            return obj

        # Stage Pack_M-250 then Pack_M-800; shared bases must upload only once
        rel250 = (
            "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Pack_M-250/gridpack.tar.xz"
        )
        rel800 = (
            "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Pack_M-800/gridpack.tar.xz"
        )
        imp250 = make_fake_import("Pack_M-250", rel250)
        imp800 = make_fake_import("Pack_M-800", rel800)

        fetched = []
        real_fetch_raw = gridpack_store.fetch_raw

        def spy_fetch(root, rel, dest):
            fetched.append(rel)
            return real_fetch_raw(root, rel, dest)

        with mock.patch.object(gridpack_store, "fetch_raw", side_effect=spy_fetch):
            imp250.run()
            imp800.run()

        # Shared bases uploaded ONCE total across both gridpacks; each overlay uploaded once
        self.assertEqual(
            fetched.count("X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/_shared/base.tar.xz"),
            1,
        )
        self.assertEqual(
            fetched.count(
                "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/_shared/base.tar.xz"
            ),
            1,
        )
        self.assertTrue(imp250.output()["manifest"].exists())
        self.assertFalse(imp250.output()["tarball"].exists())
        self.assertTrue(imp250.output().exists())

        # Worker side (RunProd): localize_gridpack assembles uncompressed .tar on the fly
        worker_dir = os.path.join(self.tmp, "worker_scratch")
        os.makedirs(worker_dir)
        with contextlib.ExitStack() as stack:
            gp_path = imp250.localize_gridpack(imp250.output(), worker_dir, stack)
            self.assertTrue(gp_path.endswith(".tar"))
            self.assertTrue(os.path.isfile(gp_path))
            members = _read_tar_contents(gp_path)
            self.assertEqual(members["base.txt"][2], b"common")
            self.assertEqual(members["mode.txt"][2], b"modeA")
            self.assertEqual(members["mass.txt"][2], b"250")
            self.assertEqual(members["runcmsgrid.sh"][1] & 0o777, 0o755)
        # Cleanup callback removes assembled gridpack.tar on ExitStack exit
        self.assertFalse(os.path.exists(gp_path))

        # Corrupt a staged layer -> worker checksum verification must fail loudly
        staged_ov = os.path.join(
            eos_root, "ProdOut/gridpacks/Pack_M-800/overlay.tar.xz"
        )
        with open(staged_ov, "ab") as f:
            f.write(b"corrupted")
        with contextlib.ExitStack() as stack:
            with self.assertRaisesRegex(ValueError, "size mismatch"):
                imp800.localize_gridpack(imp800.output(), worker_dir, stack)

        # Staged manifest missing sha256/size must be refused by localize_gridpack
        with open(
            os.path.join(eos_root, "ProdOut/gridpacks/Pack_M-800/gridpack.yaml"), "w"
        ) as f:
            f.write("schema: 1\nlayers:\n  - path: Pack_M-800/overlay.tar.xz\n")
        with contextlib.ExitStack() as stack:
            with self.assertRaisesRegex(
                ValueError, "must declare both size and sha256"
            ):
                imp800.localize_gridpack(imp800.output(), worker_dir, stack)

        # Monolithic store entry stages gridpack.tar.xz directly and worker reads it directly
        mono_rel = "H/Powheg/13p6TeV/PDF_B/GluGluH/GluGluH_M-125/gridpack.tar.xz"
        imp_mono = make_fake_import("GluGluH_M-125", mono_rel)
        imp_mono.run()
        self.assertTrue(imp_mono.output()["tarball"].exists())
        self.assertFalse(imp_mono.output()["manifest"].exists())
        with contextlib.ExitStack() as stack:
            mono_path = imp_mono.localize_gridpack(imp_mono.output(), worker_dir, stack)
            self.assertEqual(_read_tar_contents(mono_path)["hmass.txt"][2], b"125")

    def test_standalone_cli_with_system_python_no_venv(self):
        """run_tools/assemble_gridpack.py works under bare system python3 across all modes."""
        cli = os.path.join(dsprod_repo, "run_tools", "assemble_gridpack.py")
        py = (
            "/usr/bin/python3" if os.path.isfile("/usr/bin/python3") else sys.executable
        )

        # 1. --list
        r = subprocess.run(
            [py, cli, "--store", self.store, "--list", "*Pack_M-*"],
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertIn("Pack_M-250", r.stdout)
        self.assertIn("Pack_M-800", r.stdout)
        self.assertNotIn("GluGluH_M-125", r.stdout)

        # 2. --info by unique short name
        r = subprocess.run(
            [py, cli, "--store", self.store, "--info", "Pack_M-800"],
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertIn("split (3 layer(s))", r.stdout)
        self.assertIn("shared", r.stdout)

        # 3. Assemble from store by unique short name
        out_store = os.path.join(self.tmp, "cli_from_store.tar.xz")
        subprocess.run(
            [py, cli, "--store", self.store, "Pack_M-800", "-o", out_store],
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(_read_tar_contents(out_store)["mass.txt"][2], b"800")

        # 4. Assemble directly from explicit --layers
        out_layers = os.path.join(self.tmp, "cli_from_layers.tgz")
        subprocess.run(
            [
                py,
                cli,
                "--layers",
                os.path.join(
                    self.store,
                    "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/_shared/base.tar.xz",
                ),
                os.path.join(
                    self.store,
                    "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/_shared/base.tar.xz",
                ),
                os.path.join(
                    self.store,
                    "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Pack_M-250/overlay.tar.xz",
                ),
                "-o",
                out_layers,
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(_read_tar_contents(out_layers)["mass.txt"][2], b"250")

        # 5. Assemble from a staged local gridpack.yaml (EOS layout, no git/store needed)
        staged_root = os.path.join(self.tmp, "staged_gp")
        l1_src = os.path.join(
            self.store, "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/_shared/base.tar.xz"
        )
        l2_src = os.path.join(
            self.store,
            "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/_shared/base.tar.xz",
        )
        l3_src = os.path.join(
            self.store,
            "X_HH/MadGraph5_aMCatNLO/13p6TeV/PDF_A/ModeA/Pack_M-800/overlay.tar.xz",
        )
        os.makedirs(os.path.join(staged_root, "_layers"))
        os.makedirs(os.path.join(staged_root, "Pack_M-800"))
        s1 = gridpack_assembly.sha256sum(l1_src)
        s2 = gridpack_assembly.sha256sum(l2_src)
        s3 = gridpack_assembly.sha256sum(l3_src)
        shutil.copy2(
            l1_src, os.path.join(staged_root, f"_layers/{s1[:16]}_base.tar.xz")
        )
        shutil.copy2(
            l2_src, os.path.join(staged_root, f"_layers/{s2[:16]}_base.tar.xz")
        )
        shutil.copy2(l3_src, os.path.join(staged_root, "Pack_M-800/overlay.tar.xz"))
        manifest_file = os.path.join(staged_root, "Pack_M-800/gridpack.yaml")
        with open(manifest_file, "w") as f:
            f.write(
                gridpack_assembly.dump_staged_manifest(
                    [
                        gridpack_assembly.LayerSpec(
                            f"_layers/{s1[:16]}_base.tar.xz",
                            s1,
                            os.path.getsize(l1_src),
                        ),
                        gridpack_assembly.LayerSpec(
                            f"_layers/{s2[:16]}_base.tar.xz",
                            s2,
                            os.path.getsize(l2_src),
                        ),
                        gridpack_assembly.LayerSpec(
                            "Pack_M-800/overlay.tar.xz", s3, os.path.getsize(l3_src)
                        ),
                    ]
                )
            )
        out_staged = os.path.join(self.tmp, "cli_from_staged.tar")
        subprocess.run(
            [py, cli, manifest_file, "-o", out_staged],
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(_read_tar_contents(out_staged)["mass.txt"][2], b"800")
        self.assertEqual(_read_tar_contents(out_staged)["base.txt"][2], b"common")

        # 6. Wrong multi-segment or nonexistent absolute path must NOT fall back by basename
        for bad_target in (
            "X_HH/MadGraph5_aMCatNLO/13p6TeV/WRONG_PDF/ModeA/Pack_M-800",
            "/nonexistent/dir/Pack_M-800",
            "../Pack_M-800",
        ):
            r_bad = subprocess.run(
                [py, cli, "--store", self.store, "--info", bad_target],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(r_bad.returncode, 0, f"should reject {bad_target!r}")
            self.assertIn("not found", r_bad.stderr)

        # 7. Default output filename honors `--format tar` (writes Pack_M-800.tar, not .tar.xz)
        cwd_dir = os.path.join(self.tmp, "cli_cwd")
        os.makedirs(cwd_dir)
        subprocess.run(
            [py, cli, "--store", self.store, "--format", "tar", "Pack_M-800"],
            cwd=cwd_dir,
            capture_output=True,
            text=True,
            check=True,
        )
        default_tar = os.path.join(cwd_dir, "Pack_M-800.tar")
        self.assertTrue(os.path.isfile(default_tar))
        self.assertFalse(os.path.exists(os.path.join(cwd_dir, "Pack_M-800.tar.xz")))
        self.assertEqual(
            gridpack_assembly.detect_archive_compression(default_tar), "tar"
        )

    def test_real_makegridpack_workflow_proxy_with_nested_target_collection(self):
        """Verify real MakeGridpack workflow proxy `_get_existing_branches(sync=True)` honors
        OR semantics (manifest OR tarball) across branches via nested TargetCollection(0.5).
        """
        from test_shipped_setups import (
            clear_setup_cache,
            restore_resources,
            snapshot_resources,
        )

        before = snapshot_resources()
        clear_setup_cache()
        self.addCleanup(restore_resources, before)
        self.addCleanup(clear_setup_cache)

        eos_root = os.path.join(self.tmp, "wf_eos")
        data_root = os.path.join(self.tmp, "wf_data")
        os.makedirs(eos_root)
        os.makedirs(data_root)
        setup_path = os.path.join(dsprod_repo, "models/H/setups/Run3_Hto2Mu.yaml")
        with mock.patch.dict(os.environ, {"ANALYSIS_DATA_PATH": data_root}):
            wf = tasks.MakeGridpack(
                setup=setup_path,
                points="GluGluHto2Mu_M-115_*,GluGluHto2Mu_M-120_*,VBFHto2Mu_M-115_*",
                workflow="htcondor",
            )
            with mock.patch.object(
                tasks.Task,
                "remote_target",
                lambda _self, *parts: law.LocalFileTarget(
                    os.path.join(eos_root, *parts)
                ),
            ):
                bmap = wf.get_branch_map()
                self.assertEqual(len(bmap), 3)
                # Branch 0: split manifest only; Branch 1: monolithic tarball only; Branch 2: neither
                wf.as_branch(0).output()["manifest"].touch()
                wf.as_branch(1).output()["tarball"].touch()
                existing = wf.workflow_proxy._get_existing_branches(sync=True)
                self.assertEqual(sorted(existing), [0, 1])
                self.assertFalse(wf.complete())
                wf.as_branch(2).output()["manifest"].touch()
                existing_all = wf.workflow_proxy._get_existing_branches(sync=True)
                self.assertEqual(sorted(existing_all), [0, 1, 2])
                self.assertTrue(wf.complete())


if __name__ == "__main__":
    unittest.main()
