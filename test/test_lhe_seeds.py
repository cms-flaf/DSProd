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
import tempfile
import types
import unittest
from unittest import mock

dsprod_repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if dsprod_repo not in sys.path:
    sys.path.insert(0, dsprod_repo)

os.environ["ANALYSIS_PATH"] = dsprod_repo

import luigi.task_register  # noqa: E402
import yaml  # noqa: E402

from dsprod import run_step  # noqa: E402
from dsprod.processes.base import Point  # noqa: E402
from dsprod.tasks import CollectGridpacks, Task  # noqa: E402

from test_shipped_setups import (  # noqa: E402
    clear_setup_cache,
    restore_resources,
    snapshot_resources,
)

SETUPS = sorted(glob.glob(os.path.join(dsprod_repo, "models", "*", "setups", "*.yaml")))


def shipped_jobs():
    """Return `(jobs, intervals)` for every job every shipped setup defines.

    `jobs` holds `(gridpack, generator, era, dataset, params, job)`;
    `intervals` holds `(gridpack, era, dataset, params, n_jobs)`.

    luigi caches task instances by their parameters and skips `__init__` on a hit, which would
    leave the setup cache empty here and in every later module that loads the same setup -- so
    both caches are emptied on the way out, also when a setup fails to load.
    """
    jobs = []
    intervals = []
    try:
        for path in SETUPS:
            clear_setup_cache()
            luigi.task_register.Register.clear_instance_cache()
            CollectGridpacks(setup=path)
            process = Task.process
            for point in Task.all_points:
                dataset = process.point_name(point)
                for era in Task.prod_setup["eras"]:
                    n_jobs = point.n_jobs(era)
                    if not n_jobs:
                        continue
                    gridpack = process.gridpack_rel_path(point, era)
                    generator = process.gridpack(point, era).generator
                    intervals.append((gridpack, era, dataset, point.params, n_jobs))
                    for job in range(1, n_jobs + 1):
                        jobs.append(
                            (gridpack, generator, era, dataset, point.params, job)
                        )
    finally:
        clear_setup_cache()
        luigi.task_register.Register.clear_instance_cache()
    return jobs, intervals


#: genproductions' runcmsgrid_LO.sh (bin/MadGraph5_aMCatNLO, lines 83-88) multiplies the seed by
#: 10 unless that exceeds this, and then runs iteration c with seed+c; line 168 offsets MadSpin
#: by +1_000_000 (below MadGraph5's ranmar.f ceiling 30081**2 = 904_866_561).
MADGRAPH_LO_X10_LIMIT = 89999990
MADGRAPH_MADSPIN_OFFSET = 1_000_000
MADGRAPH_RANMAR_MAX = 30081 * 30081
MADGRAPH_LO_SCRIPT_LINES = (
    "run_random_start=$(($rnum*10))",
    'if [  $run_random_start -gt "89999990" ]; then',
    "rnum2=$(($rnum+1000000))",
)


def madgraph_lo_seed(seed):
    """The first seed MadGraph LO really runs with, given the one CMSSW passes."""
    return seed * 10 if seed * 10 <= MADGRAPH_LO_X10_LIMIT else seed


def repeated_seeds(jobs, first_seed, stride, effective=lambda generator, seed: seed):
    """Seeds that two jobs of the same gridpack would both run: {gridpack: [(a, b), ...]}.

    Each job owns `[first, first + stride)` from its `effective` seed; sorting by `first`
    within each gridpack catches any overlapping pair, whether aligned to `stride` or not
    (e.g. after MadGraph LO's x10).
    """
    by_gridpack = collections.defaultdict(list)
    for gridpack, generator, era, dataset, params, job in jobs:
        first = effective(generator, first_seed(era, dataset, params, job))
        by_gridpack[gridpack].append((first, era, dataset, job))
    repeats = {}
    for gridpack, entries in by_gridpack.items():
        entries.sort(key=lambda item: item[0])
        hits = []
        prev = None
        for entry in entries:
            if prev is not None and entry[0] < prev[0] + stride:
                hits.append((prev, entry))
                if len(hits) >= 3:
                    break
            prev = entry
        if hits:
            repeats[gridpack] = hits
    return repeats


class TestLheSeedsAcrossShippedSetups(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        before = snapshot_resources()
        try:
            cls.jobs, cls.intervals = shipped_jobs()
        finally:
            restore_resources(before)

    def test_the_walk_found_jobs(self):
        self.assertTrue(SETUPS, "no setup found under models/*/setups/*.yaml")
        self.assertTrue(self.jobs, "the shipped setups define no job")

    def test_the_check_catches_the_job_index_scheme(self):
        """Negative control: the old seeds (the job index) repeat across eras and final states,
        and `repeated_seeds` also catches unaligned overlaps straddling a multiple of `stride`.
        """
        old = repeated_seeds(self.jobs, lambda era, dataset, params, job: job, 1)
        self.assertTrue(
            old, "the uniqueness check does not see the job-index scheme repeat"
        )
        # unaligned windows [10_000_008, 10_000_024) and [10_000_016, 10_000_032) straddle 16
        unaligned_overlap = [
            ("gp", "MadGraph5_aMCatNLO", "Run3_2022", "A", {}, 1),
            ("gp", "MadGraph5_aMCatNLO", "Run3_2023", "B", {}, 1),
        ]
        self.assertTrue(
            repeated_seeds(
                unaligned_overlap,
                lambda era, *_: 10_000_008 if era == "Run3_2022" else 10_000_016,
                16,
            )
        )
        self.assertFalse(
            repeated_seeds(
                unaligned_overlap,
                lambda era, *_: 10_000_008 if era == "Run3_2022" else 10_000_024,
                16,
            )
        )

    def test_no_two_jobs_of_one_gridpack_share_a_seed(self):
        stride = run_step.LHE_SEED_STRIDE
        for first in {run_step.lhe_seed(e, d, p, j) for _, _, e, d, p, j in self.jobs}:
            self.assertEqual((first - run_step.LHE_SEED_BASE) % stride, 0)
        run_step.validate_lhe_seeds(self.intervals)
        repeats = repeated_seeds(self.jobs, run_step.lhe_seed, stride)
        self.assertFalse(repeats, f"LHE seeds shared within a gridpack, e.g. {repeats}")

    def test_no_two_jobs_share_a_seed_as_madgraph_runs_it(self):
        """The same, after runcmsgrid_LO.sh's x10 -- a layout that started below 9e6 could
        collide there (the x10 seed of one job lands on the raw seed of another)."""

        def effective(generator, seed):
            return madgraph_lo_seed(seed) if generator == "MadGraph5_aMCatNLO" else seed

        stride = run_step.LHE_SEED_STRIDE
        repeats = repeated_seeds(self.jobs, run_step.lhe_seed, stride, effective)
        self.assertFalse(repeats, f"MadGraph LO seeds shared, e.g. {repeats}")
        # and the layout leaves the transform out altogether
        self.assertGreater(run_step.LHE_SEED_BASE * 10, MADGRAPH_LO_X10_LIMIT)
        # negative control: with a 1e6 base, a job at seed 1_000_000 runs (x10) as 10_000_000,
        # colliding with a second job whose raw seed is 10_000_000 (slot 562_500 above 1e6)
        pair = [
            ("gp", "MadGraph5_aMCatNLO", "Run3_2022", "A", {}, 1),
            ("gp", "MadGraph5_aMCatNLO", "Run3_2023", "B", {}, 1),
        ]
        slot_for_10m = (10_000_000 - 1_000_000) // stride
        with mock.patch.object(
            run_step,
            "lhe_seed_start_slot",
            side_effect=lambda era, *_: 0 if era == "Run3_2022" else slot_for_10m,
        ):
            self.assertFalse(repeated_seeds(pair, run_step.lhe_seed, stride, effective))
            with mock.patch.object(run_step, "LHE_SEED_BASE", 1_000_000):
                self.assertTrue(
                    repeated_seeds(pair, run_step.lhe_seed, stride, effective)
                )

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
        """No new seed equals a job index the old scheme handed out, none exceeds 9e8, and
        even MadSpin's +1e6 offset stays below MadGraph5's ranmar ceiling."""
        largest_job = max(job for *_, job in self.jobs)
        self.assertLess(largest_job, run_step.LHE_SEED_BASE)
        seeds = [
            run_step.lhe_seed(era, dataset, params, job)
            for _, _, era, dataset, params, job in self.jobs
        ]
        self.assertGreaterEqual(min(seeds), run_step.LHE_SEED_BASE)
        self.assertLessEqual(
            max(seeds) + run_step.LHE_SEED_STRIDE - 1, run_step.LHE_SEED_MAX
        )
        self.assertLess(
            run_step.LHE_SEED_MAX + MADGRAPH_MADSPIN_OFFSET, MADGRAPH_RANMAR_MAX
        )


class TestLheSeedLayout(unittest.TestCase):
    def test_refuses_what_it_cannot_place(self):
        for bad_era in ("", None, 2022):
            with self.assertRaisesRegex(ValueError, "era"):
                run_step.lhe_seed(bad_era, "ds", {}, 1)
        for bad_ds in ("", None, 123):
            with self.assertRaisesRegex(ValueError, "dataset"):
                run_step.lhe_seed("Run3_2022", bad_ds, {}, 1)
        for bad_job in (0, -1, True, run_step.LHE_SEED_SLOTS + 1):
            with self.assertRaisesRegex(ValueError, "job index"):
                run_step.lhe_seed("Run3_2022", "ds", {}, bad_job)
        with self.assertRaises(ValueError):
            run_step.lhe_seed("Run3_2022", "ds", {"kl": float("nan")}, 1)

    def test_any_era_and_multi_parameter_grids_work(self):
        # Run 2 and future eras work with no era registry, and never move Run 3 seeds
        eras = ("Run2_2016", "Run2_2017", "Run2_2018", "Run3_2022", "Run4_2030")
        era_seeds = {run_step.lhe_seed(e, "HH", {"kl": 1.0}, 1) for e in eras}
        self.assertEqual(len(era_seeds), len(eras))

        # multi-parameter EFT grids (e.g. non-resonant HH) separate cleanly
        eft_points = [
            {"kl": 1.0, "kt": 1.0, "c2": 0.0, "cg": 0.0, "c2g": 0.0},
            {"kl": 2.45, "kt": 1.0, "c2": 0.0, "cg": 0.0, "c2g": 0.0},
            {"kl": 1.0, "kt": 1.0, "c2": 1.0, "cg": 0.0, "c2g": 0.0},
            {"kl": 1.0, "kt": 1.0, "c2": 0.0, "cg": 0.5, "c2g": -0.25},
        ]
        eft_seeds = {
            run_step.lhe_seed("Run3_2023", "GluGlutoHHto2B2Tau", p, 1)
            for p in eft_points
        }
        self.assertEqual(len(eft_seeds), len(eft_points))

        # dict key order does not matter (including nested dicts)
        self.assertEqual(
            run_step.lhe_seed("Run3_2023", "ds", {"a": 1, "b": {"x": 2, "y": 3}}, 1),
            run_step.lhe_seed("Run3_2023", "ds", {"b": {"y": 3, "x": 2}, "a": 1}, 1),
        )
        # None and {} match, and job-splitting keys are ignored
        self.assertEqual(
            run_step.lhe_seed("Run3_2023", "ds", None, 1),
            run_step.lhe_seed("Run3_2023", "ds", {}, 1),
        )
        self.assertEqual(
            run_step.lhe_seed("Run3_2023", "ds", {"mass": 800}, 1),
            run_step.lhe_seed(
                "Run3_2023",
                "ds",
                {"mass": 800, "events_total": 100000, "events_per_job": 1000},
                1,
            ),
        )
        # string params work and JSON framing avoids delimiter ambiguity
        self.assertNotEqual(
            run_step.lhe_seed("a_b", "c", "p", 1),
            run_step.lhe_seed("a", "b_c", "p", 1),
        )

    def test_consecutive_jobs_step_by_stride_and_wrap_safely(self):
        n_slots = run_step.lhe_seed_slots()
        with mock.patch.object(
            run_step, "lhe_seed_start_slot", return_value=n_slots - 1
        ):
            last_slot_seed = run_step.lhe_seed("Run3_2022", "ds", {}, 1)
            wrapped_seed = run_step.lhe_seed("Run3_2022", "ds", {}, 2)
        self.assertLessEqual(
            last_slot_seed + run_step.LHE_SEED_STRIDE - 1, run_step.LHE_SEED_MAX
        )
        self.assertEqual(wrapped_seed, run_step.LHE_SEED_BASE)

    def test_validate_lhe_seeds_catches_overflow_and_overlaps(self):
        # shrink the ring to 100 slots so boundary and wrap-around cases are fast and exact
        small_max = run_step.LHE_SEED_BASE + 100 * run_step.LHE_SEED_STRIDE - 1
        with mock.patch.object(run_step, "LHE_SEED_MAX", small_max):
            self.assertEqual(run_step.lhe_seed_slots(), 100)
            # single interval exceeds the slot budget
            with self.assertRaisesRegex(ValueError, "exceeds the maximum 100"):
                run_step.validate_lhe_seeds([("gp", "Run3_2022", "A", {}, 101)])
            # combined jobs on one gridpack exceed the slot budget
            with self.assertRaisesRegex(ValueError, "exceeds the maximum 100"):
                run_step.validate_lhe_seeds(
                    [
                        ("gp", "Run3_2022", "A", {}, 60),
                        ("gp", "Run3_2023", "A", {}, 41),
                    ]
                )
            # overlapping intervals on one gridpack (normal and wrap-around)
            starts = {"A": 10, "B": 15, "C": 95, "D": 2, "E": 20}
            with mock.patch.object(
                run_step,
                "lhe_seed_start_slot",
                side_effect=lambda era, ds, params=None: starts[ds],
            ):
                with self.assertRaisesRegex(ValueError, "collision"):
                    run_step.validate_lhe_seeds(
                        [
                            ("gp", "Run3_2022", "A", {}, 10),  # [10, 20)
                            ("gp", "Run3_2023", "B", {}, 5),  # [15, 20)
                        ]
                    )
                with self.assertRaisesRegex(ValueError, "collision"):
                    run_step.validate_lhe_seeds(
                        [
                            ("gp", "Run3_2022", "C", {}, 10),  # [95, 100) + [0, 5)
                            ("gp", "Run3_2023", "D", {}, 5),  # [2, 7)
                        ]
                    )
                # exact adjacency is allowed
                run_step.validate_lhe_seeds(
                    [
                        ("gp", "Run3_2022", "A", {}, 10),  # [10, 20)
                        ("gp", "Run3_2023", "E", {}, 10),  # [20, 30)
                    ]
                )
                # identical slots on distinct gridpacks are independent and allowed
                run_step.validate_lhe_seeds(
                    [
                        ("gp1", "Run3_2022", "A", {}, 10),
                        ("gp2", "Run3_2022", "A", {}, 10),
                    ]
                )

    def test_the_layout_is_pinned(self):
        """Produced samples depend on these values: a change re-seeds the remaining jobs."""
        self.assertEqual(run_step.LHE_SEED_BASE, 9_000_000)
        self.assertEqual(run_step.LHE_SEED_MAX, 900_000_000)
        self.assertEqual(run_step.LHE_SEED_STRIDE, 16)
        self.assertEqual(run_step.LHE_SEED_SLOTS, 55_687_500)
        params = {"mass": 800, "spin": 0, "final_state": "2B2L2Nu"}
        self.assertEqual(
            run_step.lhe_seed(
                "Run3_2022", "GluGlutoRadiontoHHto2B2Vto2B2L2Nu_M-800", params, 1
            ),
            546_269_312,
        )
        self.assertEqual(
            run_step.lhe_seed(
                "Run3_2022", "GluGlutoRadiontoHHto2B2Vto2B2L2Nu_M-800", params, 2
            ),
            546_269_328,
        )
        self.assertEqual(
            run_step.lhe_seed(
                "Run3_2023", "GluGlutoRadiontoHHto2B2Vto2B2L2Nu_M-800", params, 1
            ),
            406_584_816,
        )
        self.assertEqual(
            run_step.lhe_seed(
                "Run2_2018",
                "GluGlutoHHto2B2Tau_EFT_BM1",
                {"kl": 1.0, "kt": 1.0, "c2": 0.5, "cg": 0.0, "c2g": -0.25},
                1,
            ),
            396_707_200,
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

    def runprod(
        self,
        n_cpus=4,
        eras=("Run3_2022",),
        selected_eras=None,
        points=None,
        n_jobs=3,
        lhegs_threads=None,
    ):
        if points is None:
            points = [
                Point(
                    process="X_HH",
                    name="GluGlutoRadiontoHHto2B2Vto2B2L2Nu_M-800",
                    params={"mass": 800, "spin": 0, "final_state": "2B2L2Nu"},
                    events_total={e: n_jobs * 1000 for e in eras},
                    events_per_job=1000,
                )
            ]
        prod_eras = list(eras if selected_eras is None else selected_eras)
        conditions = {
            e: {
                "prod_steps": ["LHEGS"],
                "LHEGS": (
                    {"nThreads": lhegs_threads} if lhegs_threads is not None else {}
                ),
            }
            for e in eras
        }
        process = mock.Mock()
        process.point_name.side_effect = lambda p: p.name
        process.gridpack_rel_path.side_effect = lambda p, e=None: "shared/gp.tar.xz"
        return mock.Mock(
            n_cpus=n_cpus,
            prod_setup={"eras": list(eras)},
            conditions=conditions,
            all_points=list(points),
            prod_eras=prod_eras,
            prod_points=list(points),
            process=process,
        )

    def test_a_placeable_production_passes(self):
        from dsprod.tasks import RunProd

        with mock.patch("dsprod.tasks.runprod_branches", return_value=[("e", 0, 1)]):
            self.assertEqual(
                RunProd.create_branch_map(self.runprod()), {0: ("e", 0, 1)}
            )

    def test_what_is_refused(self):
        from dsprod.tasks import RunProd

        half_plus_one = run_step.LHE_SEED_SLOTS // 2 + 1
        cases = {
            "threads": self.runprod(n_cpus=run_step.LHE_SEED_STRIDE + 1),
            "nThreads": self.runprod(lhegs_threads=run_step.LHE_SEED_STRIDE + 1),
            "exceeds the maximum": self.runprod(n_jobs=run_step.LHE_SEED_SLOTS + 1),
            # total jobs across eras on a shared gridpack exceeds the budget even when only one
            # era is selected with --eras
            "total jobs exceeds": self.runprod(
                eras=("Run3_2022", "Run3_2023"),
                selected_eras=("Run3_2022",),
                n_jobs=half_plus_one,
            ),
        }
        for why, fake in cases.items():
            with self.subTest(case=why):
                with self.assertRaisesRegex(ValueError, why):
                    RunProd.create_branch_map(fake)

        # colliding intervals across eras are caught even when submitting one era alone
        fake = self.runprod(
            eras=("Run3_2022", "Run3_2023"),
            selected_eras=("Run3_2022",),
            n_jobs=10,
        )
        with mock.patch.object(
            run_step,
            "lhe_seed_start_slot",
            side_effect=lambda era, *_: 100 if era == "Run3_2022" else 105,
        ):
            with self.assertRaisesRegex(ValueError, "collision"):
                RunProd.create_branch_map(fake)

    def test_any_task_refuses_an_overflowing_setup_on_load(self):
        """Even non-RunProd tasks (e.g. CollectGridpacks / MakeGridpack) refuse a setup whose
        job counts exceed the LHE seed budget before submitting a single job."""
        before = snapshot_resources()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                events_per_job = 1000
                half_plus_one = (run_step.LHE_SEED_SLOTS // 2 + 1) * events_per_job
                cfg = {
                    "process": "X_HH",
                    "conditions": os.path.join(
                        dsprod_repo, "config", "conditions_Run3.yaml"
                    ),
                    "output": "seed_budget_test",
                    "eras": ["Run3_2023", "Run3_2023BPix"],
                    "nano_versions": {"default": ["v12"]},
                    "first_step": "LHEGS",
                    "last_step": "NANO",
                    "events_per_job": events_per_job,
                    "files_per_merge": 1,
                    "production_mode": "GluGlutoRadion",
                    "points": [
                        {
                            "name": "GluGlutoRadiontoHHto2B2Vto2B2JLNu_M-800",
                            "mass": 800,
                            "spin": 0,
                            "final_state": "2B2JLNu",
                            "events_total": {
                                "Run3_2023": half_plus_one,
                                "Run3_2023BPix": half_plus_one,
                            },
                        }
                    ],
                }
                path = os.path.join(tmp, "overflow.yaml")
                with open(path, "w") as f:
                    yaml.safe_dump(cfg, f)
                clear_setup_cache()
                luigi.task_register.Register.clear_instance_cache()
                with self.assertRaisesRegex(ValueError, "total jobs exceeds"):
                    CollectGridpacks(setup=path)
                # a failed load must leave the cache clean so a second instantiation is still refused
                with self.assertRaisesRegex(ValueError, "total jobs exceeds"):
                    CollectGridpacks(setup=path)
        finally:
            clear_setup_cache()
            luigi.task_register.Register.clear_instance_cache()
            restore_resources(before)

    def test_real_runprod_refuses_excess_threads_and_test_mode_collisions(self):
        """A real `RunProd` constructed through `Task.__init__` refuses excess `--n-cpus`,
        per-era `LHEGS` `nThreads`, and `--test` collisions where `selected_jobs` exceeds `all_points`.
        """
        from dsprod.tasks import RunProd

        before = snapshot_resources()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                cfg = {
                    "process": "X_HH",
                    "conditions": os.path.join(
                        dsprod_repo, "config", "conditions_Run3.yaml"
                    ),
                    "output": "seed_runprod_test",
                    "eras": ["Run3_2023", "Run3_2023BPix"],
                    "nano_versions": {"default": ["v12"]},
                    "first_step": "LHEGS",
                    "last_step": "NANO",
                    "events_per_job": 1000,
                    "files_per_merge": 1,
                    "production_mode": "GluGlutoRadion",
                    "points": [
                        {
                            "name": "GluGlutoRadiontoHHto2B2Vto2B2JLNu_M-800",
                            "mass": 800,
                            "spin": 0,
                            "final_state": "2B2JLNu",
                            "events_total": {
                                "Run3_2023": 1000,
                                "Run3_2023BPix": 1000,
                            },
                        }
                    ],
                }
                path = os.path.join(tmp, "valid.yaml")
                with open(path, "w") as f:
                    yaml.safe_dump(cfg, f)
                clear_setup_cache()
                luigi.task_register.Register.clear_instance_cache()
                too_many_cpus = RunProd(
                    setup=path,
                    n_cpus=run_step.LHE_SEED_STRIDE + 1,
                    workflow="local",
                )
                with self.assertRaisesRegex(ValueError, "threads"):
                    too_many_cpus.create_branch_map()

                ok_task = RunProd(setup=path, n_cpus=4, workflow="local")
                with mock.patch.dict(
                    ok_task.conditions["Run3_2023"]["LHEGS"],
                    {"nThreads": run_step.LHE_SEED_STRIDE + 1},
                ):
                    with self.assertRaisesRegex(ValueError, "nThreads"):
                        ok_task.create_branch_map()

                # --test on a setup whose raw events_per_job is 0 makes selected_jobs > all_points
                cfg_zero = dict(cfg, events_per_job=0)
                path_zero = os.path.join(tmp, "zero_epj.yaml")
                with open(path_zero, "w") as f:
                    yaml.safe_dump(cfg_zero, f)
                clear_setup_cache()
                luigi.task_register.Register.clear_instance_cache()
                test_task = RunProd(
                    setup=path_zero, test=10, n_cpus=4, workflow="local"
                )
                with mock.patch.object(
                    run_step, "lhe_seed_start_slot", return_value=42
                ):
                    with self.assertRaisesRegex(ValueError, "collision"):
                        test_task.create_branch_map()
        finally:
            clear_setup_cache()
            luigi.task_register.Register.clear_instance_cache()
            restore_resources(before)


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
            lhe_seed=9_000_048,
        )
        args.update(kwargs)
        return run_step.build_cmsdriver(step, dict(STEP_PARAMS), **args)

    def test_lhe_seed_and_run_number(self):
        cmd = self.build()
        self.assertIn("externalLHEProducer.initialSeed=int(9000048)", cmd)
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
                lhe_seed=9_000_000,
            )


if __name__ == "__main__":
    unittest.main()
