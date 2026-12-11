#!/usr/bin/env python3
"""POWHEG gridpacks: the build MakeGridpack runs, and the check that decides whether its tarball is
accepted.

`run_pwg_condor.py` exits 0 whatever happened, and a failed build still leaves a tarball behind,
so `check_powheg_gridpack` is the only thing between a broken build and a production. It is
exercised here against the central CMS gridpacks the H model reproduces: the M-120 and M-130 ones
were made from the M-125 card with only `hmass` changed, so the H model's card rendered at those
masses must pass against them -- and the same tarball must be refused once anything the check
guards is changed. The central tarballs are read from /cvmfs; without it (GitHub CI) those tests
are skipped and reported, and they are run on lxplus before a push touching this path.
"""

import io
import os
import shutil
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

dsprod_repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if dsprod_repo not in sys.path:
    sys.path.insert(0, dsprod_repo)

os.environ["ANALYSIS_PATH"] = dsprod_repo

from dsprod import registry, tasks  # noqa: E402
from dsprod.processes.base import GridpackSpec, Point  # noqa: E402

CENTRAL = "/cvmfs/cms.cern.ch/phys_generator/gridpacks/RunIII/13p6TeV/slc7_amd64_gcc10/Powheg/V2"
CENTRAL_GRIDPACKS = {
    (
        "GluGluH",
        120,
    ): "gg_H_quark-mass-effects_M-120_13p6TeV_slc7_amd64_gcc10_CMSSW_12_4_11_patch3.tgz",
    (
        "GluGluH",
        130,
    ): "gg_H_quark-mass-effects_M-130_13p6TeV_slc7_amd64_gcc10_CMSSW_12_4_11_patch3.tgz",
    ("VBFH", 120): "VBF_H_M-120_13p6TeV_slc7_amd64_gcc10_CMSSW_12_4_11_patch3.tgz",
    ("VBFH", 130): "VBF_H_M-130_13p6TeV_slc7_amd64_gcc10_CMSSW_12_4_11_patch3.tgz",
}
HAVE_CVMFS = os.path.isdir(CENTRAL)

_not_checked = []


def h_point(mode, mass):
    names = {
        "GluGluH": "GluGluHto2Mu_M-{m}_TuneCP5_13p6TeV_powheg-pythia8",
        "VBFH": "VBFHto2Mu_M-{m}_TuneCP5_withDipoleRecoil_13p6TeV_powheg-pythia8",
    }
    return Point(
        process="H",
        name=names[mode].format(m=mass),
        params={"production_mode": mode, "final_state": "2Mu", "mass": mass},
    )


def rewrite_tarball(src, dst, edit):
    """Copy a gzip tarball member by member, letting `edit(name, data)` change, drop (None) or
    keep a member, and `edit(None, None)` return members to add as {name: bytes}."""
    with tarfile.open(src, "r:*") as tin, tarfile.open(dst, "w:gz") as tout:
        for member in tin:
            data = tin.extractfile(member).read() if member.isfile() else None
            new = edit(member.name, data)
            if new is None and member.isfile():
                continue
            if member.isfile():
                member.size = len(new)
                tout.addfile(member, io.BytesIO(new))
            else:
                tout.addfile(member)
        for name, data in (edit(None, None) or {}).items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tout.addfile(info, io.BytesIO(data))


class TestGridpackSpec(unittest.TestCase):
    def test_madgraph_default_is_unchanged(self):
        spec = GridpackSpec(cards_template="/x")
        self.assertEqual(spec.generator, "MadGraph5_aMCatNLO")
        self.assertEqual(
            spec.card_files,
            ("proc_card.dat", "run_card.dat", "customizecards.dat", "extramodels.dat"),
        )

    def test_unknown_generator_is_refused(self):
        with self.assertRaisesRegex(ValueError, "not one MakeGridpack can build"):
            GridpackSpec(generator="Sherpa")

    def test_powheg_needs_its_build_environment(self):
        full = dict(
            generator="Powheg",
            process="VBF_H",
            powheg_source="src.tar.gz",
            scram_arch="slc7_amd64_gcc10",
            cmssw="CMSSW_12_4_11_patch3",
        )
        GridpackSpec(**full)
        for key in ("process", "powheg_source", "scram_arch", "cmssw"):
            with self.subTest(missing=key):
                with self.assertRaisesRegex(ValueError, key):
                    GridpackSpec(**dict(full, **{key: ""}))


class TestBuildCommand(unittest.TestCase):
    spec = GridpackSpec(
        generator="Powheg",
        process="gg_H_quark-mass-effects",
        powheg_source="powhegboxV2_rev3987_date20220622.tar.gz",
        scram_arch="slc7_amd64_gcc10",
        cmssw="CMSSW_12_4_11_patch3",
    )

    def test_script_builds_in_the_spec_release_from_the_spec_source(self):
        script = tasks.powheg_build_script(self.spec, "GluGluH_M-115")
        self.assertIn("set -eo pipefail", script)
        self.assertIn("export SCRAM_ARCH=slc7_amd64_gcc10", script)
        self.assertIn("scramv1 project CMSSW CMSSW_12_4_11_patch3", script)
        # the edit of POWHEG_SOURCE is verified, not assumed
        self.assertIn(
            "grep -qx 'POWHEG_SOURCE = \"powhegboxV2_rev3987_date20220622.tar.gz\"'",
            script,
        )
        self.assertIn(
            "python3 ./run_pwg_condor.py -p f -i GluGluH_M-115.input "
            "-m gg_H_quark-mass-effects -f GluGluH_M-115 -n 1000 -q none",
            script,
        )
        # no `-g`: an empty JHUGen card would be packed into the gridpack
        self.assertNotIn(" -g ", script)

    def test_command_runs_in_a_clean_environment_in_the_os_container(self):
        cmd = tasks.powheg_build_command(self.spec, "build_gridpack.sh")
        self.assertTrue(
            cmd.startswith("/cvmfs/cms.cern.ch/common/cmssw-el7 --command-to-run")
        )
        self.assertIn("/usr/bin/env -i ", cmd)
        self.assertIn("PATH=/usr/bin:/bin bash build_gridpack.sh", cmd)
        el9 = GridpackSpec(**dict(vars(self.spec), scram_arch="el9_amd64_gcc12"))
        self.assertIn("cmssw-el9", tasks.powheg_build_command(el9, "s.sh"))
        osx = GridpackSpec(**dict(vars(self.spec), scram_arch="osx_arm64"))
        with self.assertRaisesRegex(ValueError, "no container"):
            tasks.powheg_build_command(osx, "s.sh")

    def test_generate_dispatches_on_the_generator(self):
        fake = mock.Mock()
        tasks.MakeGridpack._generate(fake, self.spec)
        fake._generate_powheg.assert_called_once_with(self.spec)
        fake.law_job_home.assert_not_called()


class TestHModelCards(unittest.TestCase):
    def setUp(self):
        self.process = registry.get_process("H")
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)

    def test_only_hmass_changes_with_the_mass(self):
        for mode in ("GluGluH", "VBFH"):
            with self.subTest(mode=mode):
                cards = {}
                for mass in (115, 135):
                    name = self.process.render_gridpack_cards(
                        h_point(mode, mass), os.path.join(self.tmp, str(mass))
                    )
                    with open(os.path.join(self.tmp, str(mass), f"{name}.input")) as f:
                        cards[mass] = f.read().splitlines()
                diff = [(a, b) for a, b in zip(cards[115], cards[135]) if a != b]
                self.assertEqual(len(cards[115]), len(cards[135]))
                self.assertEqual(len(diff), 1, diff)
                self.assertRegex(diff[0][0], r"^hmass +115d0 ")
                self.assertRegex(diff[0][1], r"^hmass +135d0 ")

    def test_names_and_fragments(self):
        for mode in ("GluGluH", "VBFH"):
            for mass in (115, 120, 130, 135):
                point = h_point(mode, mass)
                self.process.validate(point)
                self.assertTrue(os.path.isfile(self.process.gen_fragment(point)))
        bad = h_point("GluGluH", 115)
        bad.params["mass"] = 135
        with self.assertRaisesRegex(ValueError, "should be called"):
            self.process.validate(bad)

    def test_fragment_names_are_unique_across_models(self):
        """DSProd links fragments by file name into a release shared by every model."""
        names = []
        for root, _, files in os.walk(os.path.join(dsprod_repo, "models")):
            if os.path.basename(root) == "fragments":
                names += [f for f in files if f.endswith(".py")]
        self.assertEqual(sorted(names), sorted(set(names)))


@unittest.skipUnless(HAVE_CVMFS, "needs the central gridpacks on /cvmfs")
class TestCheckAgainstCentralGridpacks(unittest.TestCase):
    """The H model's card at M-120/M-130 against the central gridpacks built from those masses."""

    def setUp(self):
        self.process = registry.get_process("H")
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp)
        self.log = os.path.join(self.tmp, "build.log")
        with open(self.log, "w") as f:
            f.write("Hunk #2 succeeded at 45 with fuzz 2 (offset 13 lines).\n")

    def card_and_spec(self, mode, mass):
        point = h_point(mode, mass)
        name = self.process.render_gridpack_cards(point, self.tmp)
        return os.path.join(self.tmp, f"{name}.input"), self.process.gridpack(point)

    def test_the_rendered_cards_reproduce_the_central_ones(self):
        for (mode, mass), file_name in CENTRAL_GRIDPACKS.items():
            with self.subTest(mode=mode, mass=mass):
                card, spec = self.card_and_spec(mode, mass)
                tasks.check_powheg_gridpack(
                    os.path.join(CENTRAL, file_name), spec, card, self.log
                )

    def assertRefused(self, tarball, spec, card, log, why):
        with self.assertRaisesRegex(RuntimeError, why):
            tasks.check_powheg_gridpack(tarball, spec, card, log)

    def test_what_the_check_refuses(self):
        card, spec = self.card_and_spec("VBFH", 120)
        central = os.path.join(CENTRAL, CENTRAL_GRIDPACKS[("VBFH", 120)])

        # another mass in the card than in the gridpack
        other, _ = self.card_and_spec("VBFH", 130)
        self.assertRefused(central, spec, other, self.log, "hmass")
        # another POWHEG-BOX, release or process than asked for
        for field, value, why in (
            ("powheg_source", "powhegboxV2_rev4122_date20250213.tar.gz", "VERSION"),
            ("cmssw", "CMSSW_13_0_14", "cmssw_version"),
            ("process", "gg_H_quark-mass-effects", "process="),
        ):
            with self.subTest(field=field):
                wrong = GridpackSpec(**dict(vars(spec), **{field: value}))
                self.assertRefused(central, wrong, card, self.log, why)
        # a patch that failed, and a build log that is not there
        bad_log = os.path.join(self.tmp, "bad.log")
        with open(bad_log, "w") as f:
            f.write("Hunk #1 FAILED at 12.\n1 out of 2 hunks FAILED\n")
        self.assertRefused(central, spec, card, bad_log, "Hunk #1 FAILED at 12")
        self.assertRefused(central, spec, card, bad_log + "x", "build log")
        # no tarball at all
        self.assertRefused(central + "x", spec, card, self.log, "not produced")

        def tampered(edit):
            path = os.path.join(self.tmp, "tampered.tgz")
            rewrite_tarball(central, path, edit)
            return path

        # a grid that is missing (pwhg_main stopped before it), a JHUGen decay switched on, the
        # placeholders runcmsgrid.sh fills in replaced, and a cross section never computed
        cases = {
            "missing": lambda n, d: None if n and n.endswith("pwggrid.dat") else d,
            "JHUGen": lambda n, d: ({"./JHUGen.input": b"x"} if n is None else d),
            "NEVENTS": lambda n, d: (
                d.replace(b"numevts NEVENTS", b"numevts 1000")
                if n and n.endswith("powheg.input")
                else d
            ),
            "total cross section": lambda n, d: (
                b"nothing\n" if n and n.endswith("pwg-stat.dat") else d
            ),
            "positive total cross section": lambda n, d: (
                b"  total (btilde+remnants) cross section in pb   NaN +- 0\n"
                if n and n.endswith("pwg-stat.dat")
                else d
            ),
            "which the card does not": lambda n, d: (
                d + b"\nbornonly 1\n" if n and n.endswith("powheg.input") else d
            ),
        }
        for why, edit in cases.items():
            with self.subTest(case=why):
                self.assertRefused(tampered(edit), spec, card, self.log, why)
        # the untouched copy still passes, so the refusals above are the edits'
        tasks.check_powheg_gridpack(tampered(lambda n, d: d), spec, card, self.log)


def tearDownModule():
    if not HAVE_CVMFS:
        _not_checked.append("the card check against the central gridpacks (no /cvmfs)")
    for item in _not_checked:
        print(f"NOT CHECKED by {os.path.basename(__file__)}: {item}", file=sys.stderr)


if __name__ == "__main__":
    unittest.main()
