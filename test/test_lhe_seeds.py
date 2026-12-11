#!/usr/bin/env python3
"""LHE seeds never repeat between the jobs that share a gridpack, and every other engine is seeded
afresh per job.

The LHE seed used to be the job index, which restarts at 1 for every era and point. One gridpack
serves every era of a point and every point that shares it (the final states of X->HH), and a
gridpack run with the same seed gives the same events, so job k of every era carried the same LHE
events -- verified on the delivered X->HH NanoAOD, where job 1 of Run3_2023 and of Run3_2023BPix
hold the same 1000 hard-process events. With concurrent generation (`generateConcurrently`, which
the central POWHEG fragments set) job k runs one generator per thread with seeds k, k+1, ..., so
consecutive jobs would share most of their generators. Every other engine kept cmsDriver's fixed
default seed, so every job placed its events at the same ~1000 vertices.

The uniqueness check runs over every point, era and job of every shipped setup, grouped by the
gridpack the jobs read, and is first shown to catch the old scheme.
"""

import collections
import contextlib
import glob
import os
import re
import sys
import types
import unittest
from unittest import mock

dsprod_repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if dsprod_repo not in sys.path:
    sys.path.insert(0, dsprod_repo)

os.environ["ANALYSIS_PATH"] = dsprod_repo

import luigi.task_register  # noqa: E402

from dsprod import run_step  # noqa: E402
from dsprod.tasks import CollectGridpacks, Task  # noqa: E402

from test_shipped_setups import (  # noqa: E402
    clear_setup_cache,
    restore_resources,
    snapshot_resources,
)

SETUPS = sorted(glob.glob(os.path.join(dsprod_repo, "models", "*", "setups", "*.yaml")))


def shipped_jobs():
    """(gridpack, generator, era, point name, variant, job index) of every job every shipped
    setup defines.

    luigi caches task instances by their parameters and skips `__init__` on a hit, which would
    leave the setup cache empty here and in every later module that loads the same setup -- so
    both caches are emptied on the way out, also when a setup fails to load.
    """
    jobs = []
    try:
        for path in SETUPS:
            clear_setup_cache()
            luigi.task_register.Register.clear_instance_cache()
            CollectGridpacks(setup=path)
            process = Task.process
            for point in Task.all_points:
                gridpack = process.gridpack_rel_path(point)
                generator = process.gridpack(point).generator
                variant = process.seed_variant(point)
                for era in Task.prod_setup["eras"]:
                    for job in range(1, point.n_jobs(era) + 1):
                        jobs.append(
                            (gridpack, generator, era, point.name, variant, job)
                        )
    finally:
        clear_setup_cache()
        luigi.task_register.Register.clear_instance_cache()
    return jobs


#: genproductions' runcmsgrid_LO.sh (bin/MadGraph5_aMCatNLO, lines 83-88) multiplies the seed by
#: 10 unless that exceeds this, and then runs iteration c with seed+c
MADGRAPH_LO_X10_LIMIT = 89999990
MADGRAPH_LO_SCRIPT_LINES = (
    "run_random_start=$(($rnum*10))",
    'if [  $run_random_start -gt "89999990" ]; then',
)


def madgraph_lo_seed(seed):
    """The first seed MadGraph LO really runs with, given the one CMSSW passes."""
    return seed * 10 if seed * 10 <= MADGRAPH_LO_X10_LIMIT else seed


def repeated_seeds(jobs, first_seed, stride, effective=lambda generator, seed: seed):
    """Seeds that two jobs of the same gridpack would both run: {gridpack: [(seed, jobs), ...]}.

    Each job owns `stride` consecutive seeds from its first; `effective` maps the seed CMSSW
    passes onto the one the generator script runs with. Seeds are compared as the first seed of
    each `stride` window, which is exact when every window starts on the same grid.
    """
    owners = collections.defaultdict(lambda: collections.defaultdict(list))
    for gridpack, generator, era, name, variant, job in jobs:
        first = effective(generator, first_seed(era, variant, job))
        owners[gridpack][first // stride].append((era, name, job, first))
    return {
        gridpack: [who for who in windows.values() if len(who) > 1][:3]
        for gridpack, windows in owners.items()
        if any(len(who) > 1 for who in windows.values())
    }


class TestLheSeedsAcrossShippedSetups(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        before = snapshot_resources()
        try:
            cls.jobs = shipped_jobs()
        finally:
            restore_resources(before)

    def test_the_walk_found_jobs(self):
        self.assertTrue(SETUPS, "no setup found under models/*/setups/*.yaml")
        self.assertTrue(self.jobs, "the shipped setups define no job")

    def test_the_check_catches_the_job_index_scheme(self):
        """Negative control: the old seeds (the job index) repeat across eras and final states."""
        old = repeated_seeds(self.jobs, lambda era, variant, job: job, 1)
        self.assertTrue(
            old, "the uniqueness check does not see the job-index scheme repeat"
        )

    def test_no_two_jobs_of_one_gridpack_share_a_seed(self):
        stride = run_step.LHE_SEED_STRIDE
        for first in {run_step.lhe_seed(e, v, j) for _, _, e, _, v, j in self.jobs}:
            self.assertEqual((first - run_step.LHE_SEED_BASE) % stride, 0)
        repeats = repeated_seeds(self.jobs, run_step.lhe_seed, stride)
        self.assertFalse(repeats, f"LHE seeds shared within a gridpack, e.g. {repeats}")

    def test_no_two_jobs_share_a_seed_as_madgraph_runs_it(self):
        """The same, after runcmsgrid_LO.sh's x10 -- a layout that started at 1e6 collided
        there (the x10 seeds of one block are the raw seeds of another)."""

        def effective(generator, seed):
            return madgraph_lo_seed(seed) if generator == "MadGraph5_aMCatNLO" else seed

        stride = run_step.LHE_SEED_STRIDE
        repeats = repeated_seeds(self.jobs, run_step.lhe_seed, stride, effective)
        self.assertFalse(repeats, f"MadGraph LO seeds shared, e.g. {repeats}")
        # and the layout leaves the transform out altogether
        self.assertGreater(run_step.LHE_SEED_BASE * 10, MADGRAPH_LO_X10_LIMIT)
        # negative control: with the 1e6 base first tried, job 7501 of the third 2022 final state
        # ran (x10) the seed of job 1 of the first 2023 one -- same gridpack, same events
        pair = [
            ("gp", "MadGraph5_aMCatNLO", "Run3_2022", "2B2Tau", 2, 7501),
            ("gp", "MadGraph5_aMCatNLO", "Run3_2023", "2B2JLNu", 0, 1),
        ]
        self.assertFalse(repeated_seeds(pair, run_step.lhe_seed, stride, effective))
        with mock.patch.object(run_step, "LHE_SEED_BASE", 1_000_000):
            self.assertTrue(repeated_seeds(pair, run_step.lhe_seed, stride, effective))

    def test_the_madgraph_script_still_does_what_is_modelled(self):
        script = os.path.join(
            dsprod_repo,
            "genproductions_scripts",
            "bin",
            "MadGraph5_aMCatNLO",
            "runcmsgrid_LO.sh",
        )
        if not os.path.exists(script):
            self.skipTest("genproductions_scripts is not checked out (CI)")
        with open(script) as f:
            text = f.read()
        for line in MADGRAPH_LO_SCRIPT_LINES:
            self.assertIn(line, text)

    def test_seeds_stay_clear_of_the_old_scheme_and_the_generator_limit(self):
        """No new seed equals a job index the old scheme handed out, none exceeds 9e8."""
        largest_job = max(job for *_, job in self.jobs)
        self.assertLess(largest_job, run_step.LHE_SEED_BASE)
        seeds = [
            run_step.lhe_seed(era, variant, job)
            for _, _, era, _, variant, job in self.jobs
        ]
        self.assertGreaterEqual(min(seeds), run_step.LHE_SEED_BASE)
        self.assertLessEqual(
            max(seeds) + run_step.LHE_SEED_STRIDE - 1, run_step.LHE_SEED_MAX
        )

    def test_every_shipped_era_has_a_seed_block(self):
        eras = {era for _, _, era, *_ in self.jobs}
        self.assertLessEqual(eras, set(run_step.LHE_SEED_ERAS))


class TestLheSeedLayout(unittest.TestCase):
    def test_refuses_what_it_cannot_place(self):
        with self.assertRaisesRegex(ValueError, "no LHE seed block"):
            run_step.lhe_seed("Run3_2099", 0, 1)
        with self.assertRaisesRegex(ValueError, "variant"):
            run_step.lhe_seed("Run3_2022", run_step.LHE_SEED_VARIANTS, 1)
        with self.assertRaisesRegex(ValueError, "variant"):
            run_step.lhe_seed("Run3_2022", -1, 1)
        with self.assertRaisesRegex(ValueError, "job index"):
            run_step.lhe_seed("Run3_2022", 0, 0)
        with self.assertRaisesRegex(ValueError, "job index"):
            run_step.lhe_seed("Run3_2022", 0, run_step.LHE_SEED_MAX_JOBS + 1)

    def test_the_last_block_fits_under_the_generator_limit(self):
        last = run_step.lhe_seed(
            run_step.LHE_SEED_ERAS[-1],
            run_step.LHE_SEED_VARIANTS - 1,
            run_step.LHE_SEED_MAX_JOBS,
        )
        self.assertLessEqual(last + run_step.LHE_SEED_STRIDE - 1, run_step.LHE_SEED_MAX)

    def test_the_layout_is_pinned(self):
        """Produced samples depend on these values: a change re-seeds the remaining jobs."""
        self.assertEqual(run_step.lhe_seed("Run3_2022", 0, 1), 9_000_000)
        self.assertEqual(run_step.lhe_seed("Run3_2022", 0, 2), 9_000_008)
        self.assertEqual(run_step.lhe_seed("Run3_2022", 1, 1), 9_800_000)
        self.assertEqual(run_step.lhe_seed("Run3_2022EE", 0, 1), 21_800_000)
        self.assertEqual(
            run_step.LHE_SEED_ERAS[:5],
            ("Run3_2022", "Run3_2022EE", "Run3_2023", "Run3_2023BPix", "Run3_2024"),
        )


def customise_lines(cmd):
    """The `--customise_commands` lines of a cmsDriver command, as cmsDriver splits them."""
    marker = "--customise_commands '"
    body = cmd[cmd.index(marker) + len(marker) :]
    body = body[: body.rindex("'")]
    return [line.lstrip() for line in body.split("\\n")]


def cmsdriver_rewrite(line):
    """`process.x` -> `self.process.x`, as ConfigBuilder.executeAndRemember does."""
    return re.sub(
        r"([^a-zA-Z_0-9]|^)(process)([^a-zA-Z_0-9])", r"\1self.process\3", line
    )


class _FakeCms:
    """Accepts the `cms.*` constructors the customise lines call (cms.untracked.string(...))."""

    def __getattr__(self, name):
        return self

    def __call__(self, *args, **kwargs):
        return self


FakeCms = _FakeCms()


class _Anything:
    """An attribute bag that creates nested attributes on demand (process.x.y.z = ...)."""

    def __getattr__(self, name):
        value = _Anything()
        setattr(self, name, value)
        return value


@contextlib.contextmanager
def fake_cmssw():
    """A stand-in `IOMC.RandomEngine.RandomServiceHelper` and a process to customise."""
    populated = []

    class RandomNumberServiceHelper:
        def __init__(self, service):
            self.service = service

        def populate(self, *exclude):
            populated.append(exclude)

    modules = {
        "IOMC": types.ModuleType("IOMC"),
        "IOMC.RandomEngine": types.ModuleType("IOMC.RandomEngine"),
        "IOMC.RandomEngine.RandomServiceHelper": types.ModuleType(
            "IOMC.RandomEngine.RandomServiceHelper"
        ),
    }
    modules["IOMC.RandomEngine.RandomServiceHelper"].RandomNumberServiceHelper = (
        RandomNumberServiceHelper
    )
    saved = {name: sys.modules.get(name) for name in modules}
    sys.modules.update(modules)
    fake_self = types.SimpleNamespace(process=_Anything())
    try:
        yield fake_self, populated
    finally:
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


class TestSeedsCheckedAtSubmission(unittest.TestCase):
    """A seed that cannot be placed fails the branch map, not every job on the grid."""

    def runprod(self, n_cpus=4, eras=("Run3_2022",), variant=0, n_jobs=3):
        point = mock.Mock()
        point.n_jobs.return_value = n_jobs
        fake = mock.Mock(n_cpus=n_cpus, prod_eras=list(eras), prod_points=[point])
        fake.process.seed_variant.return_value = variant
        return fake

    def test_a_placeable_production_passes(self):
        from dsprod.tasks import RunProd

        with mock.patch("dsprod.tasks.runprod_branches", return_value=[("e", 0, 1)]):
            self.assertEqual(
                RunProd.create_branch_map(self.runprod()), {0: ("e", 0, 1)}
            )

    def test_what_is_refused(self):
        from dsprod.tasks import RunProd

        cases = {
            "threads": self.runprod(n_cpus=run_step.LHE_SEED_STRIDE + 1),
            "seed block": self.runprod(eras=("Run3_2099",)),
            "variant": self.runprod(variant=run_step.LHE_SEED_VARIANTS),
            "job index": self.runprod(n_jobs=run_step.LHE_SEED_MAX_JOBS + 1),
        }
        for why, fake in cases.items():
            with self.subTest(case=why):
                with self.assertRaisesRegex(ValueError, why):
                    RunProd.create_branch_map(fake)


STEP_PARAMS = {
    "eventcontent": "RAWSIM,LHE",
    "datatier": "GEN-SIM,LHE",
    "GlobalTag": "gt",
    "step": "LHE,GEN,SIM",
    "geometry": "DB:Extended",
    "era": "Run3",
    "beamspot": "bs",
    "comEnergy": 13600,
}


class TestCmsDriverSeeding(unittest.TestCase):
    def build(self, step="LHEGS", **kwargs):
        args = dict(
            seed=7,
            n_evt=100,
            gridpack="/gp.tar.xz",
            fragment_rel="Configuration/GenProduction/python/f.py",
            n_threads=4,
            lhe_seed=1_000_048,
        )
        args.update(kwargs)
        return run_step.build_cmsdriver(step, dict(STEP_PARAMS), **args)

    def test_lhe_seed_and_run_number(self):
        cmd = self.build()
        self.assertIn("externalLHEProducer.initialSeed=int(1000048)", cmd)
        # the run number stays the job index, which names the produced files and records
        self.assertIn("process.source.firstRun = cms.untracked.uint32(7)", cmd)
        self.assertNotIn("initialSeed=int(7)", cmd)

    def test_every_step_randomizes_the_other_engines(self):
        for step in ("LHEGS", "DIGIPremixHLT", "RECO", "MINIAOD", "NANO"):
            with self.subTest(step=step):
                self.assertIn(run_step.RANDOMIZE_SEEDS, self.build(step))
        # before the LHE seed is set, and with the LHE producer excluded from it
        cmd = self.build()
        self.assertLess(
            cmd.index(run_step.RANDOMIZE_SEEDS),
            cmd.index("externalLHEProducer.initialSeed"),
        )
        self.assertIn('.populate("externalLHEProducer")', cmd)

    def test_the_command_line_quoting_survives(self):
        """`--customise_commands` is single-quoted: the added line must not close it."""
        self.assertNotIn("'", run_step.RANDOMIZE_SEEDS)

    def test_every_customise_line_runs_on_its_own_as_cmsdriver_runs_it(self):
        """cmsDriver execs each `--customise_commands` line separately (ConfigBuilder
        `addCustomiseCmdLine` -> `executeAndRemember`, with `process` rewritten to
        `self.process`), then writes them into the config that cmsRun reads as one module. Both
        are replayed here against stand-ins; the import-then-call form split over two lines
        failed the first way with `NameError` in every job."""
        for step in ("LHEGS", "RECO"):
            with self.subTest(step=step):
                lines = customise_lines(self.build(step))
                with fake_cmssw() as (fake_self, populated):
                    for line in lines:
                        # a fresh namespace per line, as ConfigBuilder's exec() gives
                        exec(
                            cmsdriver_rewrite(line), {"cms": FakeCms, "self": fake_self}
                        )
                    self.assertEqual(populated, [("externalLHEProducer",)])
                with fake_cmssw() as (fake_self, populated):
                    module = {"cms": FakeCms, "process": fake_self.process}
                    exec("\n".join(lines), module)
                    self.assertEqual(populated, [("externalLHEProducer",)])
        # the stand-in is strict enough to see the defect it guards against
        split = (
            "from IOMC.RandomEngine.RandomServiceHelper import RandomNumberServiceHelper",
            "RandomNumberServiceHelper(process.RandomNumberGeneratorService).populate()",
        )
        with fake_cmssw() as (fake_self, _):
            with self.assertRaises(NameError):
                for line in split:
                    exec(cmsdriver_rewrite(line), {"cms": FakeCms, "self": fake_self})

    def test_lhegs_without_lhe_seed_is_refused(self):
        with self.assertRaisesRegex(ValueError, "needs an LHE seed"):
            self.build(lhe_seed=None)
        # the other steps do not generate LHE events and need none
        self.build("RECO", lhe_seed=None)

    def test_more_threads_than_reserved_seeds_is_refused(self):
        self.build(n_threads=run_step.LHE_SEED_STRIDE)
        with self.assertRaisesRegex(ValueError, "past the"):
            self.build(n_threads=run_step.LHE_SEED_STRIDE + 1)
        # a per-step nThreads in the conditions is what cmsDriver gets, so it is what counts
        params = dict(STEP_PARAMS, nThreads=run_step.LHE_SEED_STRIDE + 1)
        with self.assertRaisesRegex(ValueError, "past the"):
            run_step.build_cmsdriver(
                "LHEGS",
                params,
                seed=1,
                n_evt=1,
                gridpack="/g",
                fragment_rel="f.py",
                n_threads=1,
                lhe_seed=1_000_000,
            )


if __name__ == "__main__":
    unittest.main()
