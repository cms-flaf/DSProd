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
import glob
import os
import sys
import unittest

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
    """(gridpack, era, point name, variant, job index) of every job every shipped setup defines.

    luigi caches task instances by their parameters and skips `__init__` on a hit, which would
    leave the setup cache empty here and in every later module that loads the same setup.
    """
    jobs = []
    for path in SETUPS:
        clear_setup_cache()
        luigi.task_register.Register.clear_instance_cache()
        CollectGridpacks(setup=path)
        process = Task.process
        for point in Task.all_points:
            gridpack = process.gridpack_rel_path(point)
            variant = process.seed_variant(point)
            for era in Task.prod_setup["eras"]:
                for job in range(1, point.n_jobs(era) + 1):
                    jobs.append((gridpack, era, point.name, variant, job))
    clear_setup_cache()
    luigi.task_register.Register.clear_instance_cache()
    return jobs


def repeated_seeds(jobs, first_seed, stride):
    """Seeds that two jobs of the same gridpack would both run: {gridpack: [(seed, jobs), ...]}."""
    owners = collections.defaultdict(lambda: collections.defaultdict(list))
    for gridpack, era, name, variant, job in jobs:
        first = first_seed(era, variant, job)
        for seed in range(first, first + stride):
            owners[gridpack][seed].append((era, name, job))
    return {
        gridpack: [(seed, who) for seed, who in seeds.items() if len(who) > 1]
        for gridpack, seeds in owners.items()
        if any(len(who) > 1 for who in seeds.values())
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
        repeats = repeated_seeds(self.jobs, run_step.lhe_seed, stride)
        sample = {g: r[:3] for g, r in list(repeats.items())[:3]}
        self.assertFalse(repeats, f"LHE seeds shared within a gridpack, e.g. {sample}")

    def test_seeds_stay_clear_of_the_old_scheme_and_the_generator_limit(self):
        """No new seed equals a job index the old scheme handed out, none exceeds 9e8."""
        largest_job = max(job for *_, job in self.jobs)
        self.assertLess(largest_job, run_step.LHE_SEED_BASE)
        seeds = [
            run_step.lhe_seed(era, variant, job)
            for _, era, _, variant, job in self.jobs
        ]
        self.assertGreaterEqual(min(seeds), run_step.LHE_SEED_BASE)
        self.assertLessEqual(
            max(seeds) + run_step.LHE_SEED_STRIDE - 1, run_step.LHE_SEED_MAX
        )

    def test_every_shipped_era_has_a_seed_block(self):
        eras = {era for _, era, *_ in self.jobs}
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
        self.assertEqual(run_step.lhe_seed("Run3_2022", 0, 1), 1_000_000)
        self.assertEqual(run_step.lhe_seed("Run3_2022", 0, 2), 1_000_008)
        self.assertEqual(run_step.lhe_seed("Run3_2022", 1, 1), 1_800_000)
        self.assertEqual(run_step.lhe_seed("Run3_2022EE", 0, 1), 13_800_000)
        self.assertEqual(
            run_step.LHE_SEED_ERAS[:5],
            ("Run3_2022", "Run3_2022EE", "Run3_2023", "Run3_2023BPix", "Run3_2024"),
        )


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
                cmd = self.build(step)
                for line in run_step.RANDOMIZE_SEEDS:
                    self.assertIn(line, cmd)
        # before the LHE seed is set, and with the LHE producer excluded from it
        cmd = self.build()
        self.assertLess(
            cmd.index(run_step.RANDOMIZE_SEEDS[-1]),
            cmd.index("externalLHEProducer.initialSeed"),
        )
        self.assertIn('.populate("externalLHEProducer")', cmd)

    def test_the_command_line_quoting_survives(self):
        """`--customise_commands` is single-quoted: the added lines must not close it."""
        for line in run_step.RANDOMIZE_SEEDS:
            self.assertNotIn("'", line)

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
