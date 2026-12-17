"""DSProd law task framework: base Task + HTCondor workflow.

Phase 1 provides the generic scaffolding shared by every production task:
  * `Task` — loads the production setup (points via the process module) and the per-era
    conditions, and provides storage/target helpers.
  * `HTCondorWorkflow` (+ kerberos-renewing proxy) — long CMSSW jobs on HTCondor.
The concrete production tasks (MakeGridpack, RunProd, NanoMergeTask, MakeManifest) are
added in later phases and reuse these bases.
"""

import contextlib
import copy
import datetime
import fnmatch
import glob
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import law
import luigi
import luigi.configuration
import luigi.interface
import luigi.task_register
import luigi.worker
import yaml

from . import gridpack_assembly, gridpack_store, registry, run_step
from .config import get_global
from .crab import CrabWorkflow
from .law_wlcg import WLCGFileSystem, WLCGFileTarget
from .tools import (
    CreateVomsProxy,
    ResyncExistingBranchesProxy,
    StopOnMassInitialRetryProxy,
    on_batch_node,
    ps_call,
    submitted_task_family,
    timed_call_wrapper,
    update_kerberos_ticket,
)
from .watchdog import HEARTBEAT_DIR, with_heartbeat

law.contrib.load("htcondor")

#: path prefixes that must be served by a remote (WLCG/gfal) target
_REMOTE_PREFIXES = ("davs://", "root://", "gsiftp://", "/eos/")

#: lazily-built default file system (a remote one needs a valid VOMS proxy at construction time).
_fs_cache = {}


def get_fs(key="fs_default", fallback=None):
    """A file system named by an `fs_*` key of the global/user config (FLAF notation): one URI
    carrying protocol, host and base path, e.g.
    `davs://eoshome-k.cern.ch:8444/eos/user/k/kandroso/DSProd/`. A plain `/...` path gives a local
    file system instead. Remote access goes through the gfal-CLI interface, which also works on
    CRAB workers (where the gfal2 python module law.contrib.gfal needs is unavailable).

    Every product of every backend (local, htcondor, crab) goes to `fs_default`. `fallback` names
    the key to use when `key` is not configured, which is how an optional file system defaults to
    the products' one.
    """
    if key in _fs_cache:
        return _fs_cache[key]
    base = get_global().get(key)
    if not base:
        if fallback:
            return get_fs(fallback)
        raise RuntimeError(
            f"No file system defined for `{key}`. Please define it in "
            "config/user_custom.yaml, e.g.\n"
            f"  {key}: davs://eoshome-k.cern.ch:8444/eos/user/k/kandroso/DSProd/"
        )
    _fs_cache[key] = (
        law.LocalFileSystem(base=base) if base.startswith("/") else WLCGFileSystem(base)
    )
    return _fs_cache[key]


def get_watchdog_fs():
    """Where the watchdog's heartbeat flags live.

    `fs_watchdog` if configured, else `fs_default`. Worth separating: the flags are one small
    overwrite per job per interval on a single directory, which is a metadata load quite unlike
    the products' few large writes, and a heartbeat is most useful on an endpoint whose
    availability is independent of the one the products go to.
    """
    return get_fs("fs_watchdog", fallback="fs_default")


def copy_param(ref_param, new_default):
    param = copy.deepcopy(ref_param)
    param._default = new_default
    return param


def is_remote_path(path):
    return path.startswith(_REMOTE_PREFIXES)


def to_abs_path(path):
    """Absolute form of a setup or config path given relative to `ANALYSIS_PATH`."""
    if len(path) == 0:
        return os.getenv("ANALYSIS_PATH")
    if path[0] == "/" or is_remote_path(path):
        return path
    return os.path.join(os.getenv("ANALYSIS_PATH"), path)


#: the resources a setup may request per task, in the units of the task's own parameters:
#: `max_runtime` in hours, `memory` in MB per job, `n_cpus` in cores
SETUP_RESOURCES = ("max_runtime", "memory", "n_cpus")

#: setups parsed in this process, by absolute path
_setup_cache = {}


def load_setup(path):
    """Parse a production setup, once per path, and apply its `resources:` to this process."""
    if path not in _setup_cache:
        with open(path, "r") as f:
            setup = yaml.safe_load(f)
        _setup_cache[path] = (setup, setup_resources(setup, path))
    setup, settings = _setup_cache[path]
    # applied on every call, not only on the parse: the settings have to be in the configuration
    # of whatever process is resolving parameters right now, and the parse is what is cached
    cfg = luigi.configuration.get_config()
    for family, name, value in settings:
        cfg.set(family, name, value)
    return setup


def setup_resources(setup, path):
    """A setup's `resources:` block as `(task family, parameter, value)` for luigi's config.

    What a job needs is a property of the production, not of the code: one model's gridpack takes
    minutes where another's takes hours, and a denser era needs more memory per event than a light
    one. The numbers therefore belong next to the points they describe, and each setup carries its
    own.

    luigi's config layer is deliberately where they land. It sits between a parameter's default and
    the command line, so a setup overrides the default and `--RunProd-max-runtime 30h` still
    overrides the setup; and because nothing is patched onto the task afterwards, the submitted job
    configuration, the branch tasks and the command line a job is launched with all read one value.
    """
    # the block is read in full before any of it is applied, so a mistake in its second entry
    # cannot leave the first one set in a process that is about to report the mistake
    settings = []
    resources = setup.get("resources") or {}
    if not isinstance(resources, dict):
        raise RuntimeError(
            f"{path}: resources: expected a mapping of task name to requests, got {resources!r}"
        )
    for task_name, requested in resources.items():
        task_cls = _resource_task_cls(task_name, path)
        params = dict(task_cls.get_params())
        for name, value in (requested or {}).items():
            if name not in SETUP_RESOURCES:
                raise RuntimeError(
                    f"{path}: resources: {task_name}: '{name}' is not a resource a setup sets "
                    f"({', '.join(SETUP_RESOURCES)})"
                )
            # as a string, so the parameter parses it exactly as it would the same value on the
            # command line -- `max_runtime: 16` and `max_runtime: 16h` therefore both mean 16 hours
            if isinstance(value, bool) or not isinstance(value, (int, float, str)):
                raise RuntimeError(
                    f"{path}: resources: {task_name}: {name}: expected a number, got {value!r}"
                )
            try:
                parsed = params[name].parse(str(value))
            except Exception as exc:
                raise RuntimeError(
                    f"{path}: resources: {task_name}: {name}: {value!r} is not a value this "
                    f"setting takes ({exc})"
                ) from None
            # A setup states what its jobs need. Nothing here means "no request": zero runtime is
            # no limit on CRAB and a negative one on HTCondor, and a zero memory or core count is
            # the framework's own marker for "work it out", which a setup says by leaving the key
            # out -- one meaning, one spelling.
            if parsed <= 0:
                raise RuntimeError(
                    f"{path}: resources: {task_name}: {name}: {value!r} asks for nothing. Leave "
                    f"the key out to let DSProd decide {name} for this task"
                )
            settings.append((task_cls.get_task_family(), name, str(value)))
    return settings


def _resource_task_cls(task_name, path):
    """The DSProd task a `resources:` entry names, or an error listing the ones it could name.

    Only a task that can actually be run counts. luigi resolves a config section per concrete task
    family, so a request written against a shared base class -- `HTCondorWorkflow`, which carries
    all three parameters -- would be accepted and then apply to nothing at all.
    """
    tasks_by_name = _resource_tasks()
    if task_name not in tasks_by_name:
        raise RuntimeError(
            f"{path}: resources: '{task_name}' is not a production task that runs on a batch "
            f"system; resources can be set for {', '.join(sorted(tasks_by_name))}"
        )
    return tasks_by_name[task_name]


def _resource_tasks():
    """The runnable tasks that take resource requests, by the name a setup calls them."""
    found = {}
    for name in luigi.task_register.Register.task_names():
        try:
            cls = luigi.task_register.Register.get_task_cls(name)
        except luigi.task_register.TaskClassException:
            continue
        if issubclass(cls, Task) and all(
            p in dict(cls.get_params()) for p in SETUP_RESOURCES
        ):
            found[name] = cls
    return found


def select_by_pattern(values, patterns, option, setup, key=lambda v: v):
    """Filter `values` by fnmatch `patterns`; no patterns keeps everything.

    Matching nothing is an error: a run that silently produces nothing is worse than one that
    refuses to start.
    """
    if not patterns:
        return list(values)
    selected = [v for v in values if any(fnmatch.fnmatch(key(v), p) for p in patterns)]
    if not selected:
        raise RuntimeError(f"{option} {','.join(patterns)} matches nothing in {setup}")
    return selected


def _git_head(path):
    """Commit a checkout is on, for provenance records ("unknown" outside a git checkout)."""
    try:
        out = subprocess.run(
            ["git", "-C", path or ".", "rev-parse", "HEAD"],
            capture_output=True,
            check=True,
        )
        return out.stdout.decode().strip()
    except (subprocess.CalledProcessError, OSError):
        return "unknown"


def _setup_lhe_seed_intervals(process, eras, points, selected_jobs=None):
    """`(gridpack, era, dataset, params, n_jobs)` entries for LHE seed validation."""
    selected_jobs = selected_jobs or {}
    intervals = []
    for era in eras:
        for point in points:
            dataset = process.point_name(point)
            n_jobs = max(point.n_jobs(era), selected_jobs.get((era, dataset), 0))
            if n_jobs:
                intervals.append(
                    (
                        process.gridpack_rel_path(point, era),
                        era,
                        dataset,
                        point.params,
                        n_jobs,
                    )
                )
    return intervals


def runprod_branches(eras, points):
    """Ordered (era, point_index, seed) list — the single source of RunProd branch numbering.

    Shared by RunProd.create_branch_map and NanoMergeTask (which inverts it to find the RunProd
    branch id of each seed it merges), so the two never drift.
    """
    out = []
    for era in eras:
        for pi, point in enumerate(points):
            for job in range(point.n_jobs(era)):
                out.append((era, pi, job + 1))  # seed = 1-based job index
    return out


#: how far `PruneProducedRecords` climbs to establish that a directory is really absent; the
#: deepest it asks about is `<products>/produced/nanoAOD_<version>/<era>/<point>`
_absence_climb_limit = 5


def _parent_of(dir_target):
    """The directory above `dir_target`, or None once there is none.

    The file system's base is the top: asking a target at the base for its parent yields one with
    an empty path, which law refuses to build ("when no target path is defined, is_tmp must be
    set"). A climb looking for the first ancestor that answers must read that as "nowhere else to
    ask", not as a failure.
    """
    try:
        return dir_target.parent
    except Exception:
        return None


def merge_groups(seeds, files_per_merge):
    """Ordered (group index, seeds) pairs — the single source of NanoMergeTask's grouping.

    Shared by `NanoMergeTask.create_branch_map` and `BackfillProducedRecords` (which needs to
    know which seeds a merged file accounts for), so the two never drift.
    """
    return [
        (group, seeds[start : start + files_per_merge])
        for group, start in enumerate(range(0, len(seeds), files_per_merge))
    ]


def premix_dataset_for_era(conditions, era):
    """The `dbs:` pileup dataset an era's steps resolve, or None when it has no premix step."""
    for step in conditions[era]["prod_steps"]:
        params = run_step.resolve_step_params(conditions, era, step)
        pileup = str(params.get("pileup_input") or "")
        if pileup.startswith("dbs:") or pileup.startswith("das:"):
            return pileup[4:]
    return None


def cmssw_releases_for_era(conditions, era):
    """Sorted unique (SCRAM_ARCH, CMSSW) needed to produce `era` (all prod_steps + NANO versions)."""
    releases = set()
    for step in conditions[era]["prod_steps"]:
        if step == "NANO":
            for version in conditions[era]["NANO"].get("versions", {}):
                p = run_step.resolve_step_params(
                    conditions, era, "NANO", version=version
                )
                releases.add((p["SCRAM_ARCH"], p["CMSSW"]))
                # the merge may run in a different release (haddnano.py), which must be installed
                m = run_step.merge_params(p)
                releases.add((m["SCRAM_ARCH"], m["CMSSW"]))
        else:
            p = run_step.resolve_step_params(conditions, era, step)
            releases.add((p["SCRAM_ARCH"], p["CMSSW"]))
    return sorted(releases)


class Task(law.Task):
    setup = luigi.Parameter(description="path to the production setup YAML")
    eras = law.CSVParameter(
        default=(),
        description="produce only the eras matching one of these patterns (fnmatch globs, e.g. "
        "'Run3_2023*'); default: every era of the setup",
    )
    points = law.CSVParameter(
        default=(),
        description="produce only the points whose name matches one of these patterns "
        "(fnmatch globs, e.g. '*_M-800'); default: every point of the setup",
    )
    test = luigi.IntParameter(
        default=0,
        description="test mode: produce this many events per point and era in a single job, "
        "into a separate `<output>_test` area; 0 (default) = full production",
    )
    nano_versions = law.CSVParameter(
        default=(),
        description="produce only these NanoAOD versions (e.g. 'v12'); default: the versions the "
        "setup lists for each era. Narrows the setup, never widens it",
    )

    # class-level cache: a single setup is loaded once per process
    setup_path = None
    prod_setup = None
    conditions = None
    process = None
    all_points = None

    @classmethod
    def get_param_values(cls, params, args, kwargs):
        # The setup is read here, before luigi resolves this task's parameters, because that is
        # the moment its `resources:` block has to be in place: it acts through the config layer
        # luigi consults while resolving, so `__init__` would be too late.
        given = dict(zip([name for name, _ in params], args))
        given.update(kwargs)
        setup = given.get("setup")
        if setup is None:
            setup_param = dict(params)["setup"]
            if setup_param.has_task_value(cls.get_task_family(), "setup"):
                setup = setup_param.task_value(cls.get_task_family(), "setup")
        if setup:
            load_setup(to_abs_path(setup))
        return super(Task, cls).get_param_values(params, args, kwargs)

    def __init__(self, *args, **kwargs):
        super(Task, self).__init__(*args, **kwargs)
        setup_path = self.to_abs(self.setup)
        if Task.setup_path is None:
            try:
                Task.prod_setup = load_setup(setup_path)
                cond_path = self.to_abs(Task.prod_setup["conditions"])
                with open(cond_path, "r") as f:
                    Task.conditions = yaml.safe_load(f)
                Task.process = registry.get_process(Task.prod_setup["process"])
                Task.all_points = Task.process.enumerate_points(Task.prod_setup)
                if self.test == 0:
                    self._validate_merge_granularity()
                self._validate_lhe_seeds()
                Task.setup_path = setup_path
            except Exception:
                Task.setup_path = None
                Task.prod_setup = None
                Task.conditions = None
                Task.process = None
                Task.all_points = None
                raise
        if setup_path != Task.setup_path:
            raise RuntimeError(
                f"Inconsistent setup path: {setup_path} != {Task.setup_path}"
            )
        self.prod_setup = Task.prod_setup
        self.conditions = Task.conditions
        self.process = Task.process
        self.all_points = Task.all_points
        self.prod_eras = select_by_pattern(
            Task.prod_setup["eras"], self.eras, "--eras", self.setup
        )
        self.prod_points = self._select_points(Task.all_points)
        _, setup_full_name = os.path.split(setup_path)
        self.setup_name, _ = os.path.splitext(setup_full_name)

    def _validate_merge_granularity(self):
        """Refuse a setup whose samples would not fill whole merged files.

        `NanoMergeTask` groups `files_per_merge` production files into one product, so a sample is
        delivered as `events_total / (events_per_job * files_per_merge)` files. When that does not
        divide, the last group is short and the sample becomes N full files plus a stub -- which
        makes a later top-up production awkward to reason about, since "how many more files do I
        need" no longer has a whole-number answer. Checked on the setup itself, so any task refuses
        it, not only the merge. `--test` is exempt: it deliberately produces a single short job.
        """
        wanted = int(self.prod_setup["events_per_job"])
        per_file = wanted * int(self.prod_setup.get("files_per_merge", 20))
        # The validation below divides by the setup's job size, while `RunProd` produces
        # `point.events_per_job` events and `n_jobs()` counts seeds with it. A point carrying its
        # own size would therefore be validated against a number it does not use, and deliver
        # merged files of a size nobody asked for.
        resized = sorted(
            {
                (point.name, int(point.events_per_job or 0))
                for point in Task.all_points
                if int(point.events_per_job or 0) != wanted
            }
        )
        if resized:
            shown = ", ".join(f"{name} ({size})" for name, size in resized[:6])
            more = f" ... and {len(resized) - 6} more" if len(resized) > 6 else ""
            raise RuntimeError(
                f"{self.setup}: events_per_job is a property of the setup ({wanted}), but "
                f"{len(resized)} point(s) carry a different one: {shown}{more}. The merge "
                "contract is one file per events_per_job x files_per_merge events, so a "
                "per-point size silently changes the size of the delivered files."
            )
        bad = [
            f"{point.name} / {era}: {n} events"
            for point in Task.all_points
            for era, n in sorted(point.events_total.items())
            if n and n % per_file
        ]
        if bad:
            shown = "\n  ".join(bad[:8])
            more = f"\n  ... and {len(bad) - 8} more" if len(bad) > 8 else ""
            raise RuntimeError(
                f"{self.setup}: events_total must be a multiple of events_per_job x "
                f"files_per_merge ({per_file}), otherwise the last merged file of a sample is "
                f"incomplete:\n  {shown}{more}"
            )

    def _validate_lhe_seeds(self):
        """Refuse a setup whose job counts exceed the LHE seed budget or overlap on a gridpack.

        Checked on the setup itself, so any task refuses it before submitting gridpack or
        production jobs, not only `RunProd`.
        """
        run_step.validate_lhe_seeds(
            _setup_lhe_seed_intervals(
                Task.process, Task.prod_setup["eras"], Task.all_points
            )
        )

    def _select_points(self, points):
        """Apply `--points`, the era selection and `--test`.

        Selecting a subset only narrows what this run produces: output paths are keyed by era,
        point name and seed, never by branch id, so a selective run writes exactly where the full
        production would.
        """
        points = select_by_pattern(
            points, self.points, "--points", self.setup, key=lambda p: p.name
        )
        # a point that produces nothing in the selected eras is not part of this run at all —
        # its gridpack would otherwise be prepared for no reason
        points = [p for p in points if any(p.n_events(e) > 0 for e in self.prod_eras)]
        if not points:
            raise RuntimeError(
                f"no selected point of {self.setup} produces events in eras "
                f"{','.join(self.prod_eras)}"
            )
        if self.test > 0:
            # one short job per point and era, wherever the setup produces that point
            points = [
                replace(
                    p,
                    events_total={
                        era: self.test for era, n in p.events_total.items() if n > 0
                    },
                    events_per_job=self.test,
                )
                for p in points
            ]
        return points

    # ---- setup accessors ----------------------------------------------------
    def gridpack_points(self):
        """One representative point per *distinct* gridpack, in setup order.

        Points sharing a gridpack (same `gridpack_name`) collapse to one entry — the single source
        of MakeGridpack branch numbering, mirrored by `gridpack_index()`.
        """
        seen = {}
        for point in self.prod_points:
            seen.setdefault(self.process.gridpack_name(point), point)
        return list(seen.values())

    def gridpack_index(self):
        """gridpack name -> MakeGridpack branch id."""
        return {
            self.process.gridpack_name(p): i
            for i, p in enumerate(self.gridpack_points())
        }

    def era_nano_versions(self, era):
        """NanoAOD versions to produce for `era` (per-era setup entry, else global default),
        narrowed by `--nano-versions`.

        Every version is a full copy of the era's events, so dropping one halves what the era
        costs on storage -- a 2022/2023 era measures 5.3 kB/event in v12 and 6.7 in v15. The
        setup states what an era *can* produce; `--nano-versions` chooses among those at run time,
        so a cheaper pass needs no second setup file.
        """
        nv = self.prod_setup.get("nano_versions", {})
        versions = nv.get(era, nv.get("default", [])) if isinstance(nv, dict) else nv
        versions = list(versions)
        if not self.nano_versions:
            return versions
        selected = [v for v in versions if v in self.nano_versions]
        if not selected:
            # the same rule as --eras/--points: refusing to start beats producing nothing
            raise RuntimeError(
                f"--nano-versions {','.join(self.nano_versions)} leaves {era} with nothing to "
                f"produce; the setup gives it {','.join(versions) or '(none)'} in {self.setup}"
            )
        return selected

    # ---- path / target helpers ---------------------------------------------
    def ana_path(self):
        return os.getenv("ANALYSIS_PATH")

    def ana_data_path(self):
        return os.getenv("ANALYSIS_DATA_PATH")

    def to_abs(self, path):
        return to_abs_path(path)

    def store_parts(self):
        """Local (job/bookkeeping) directory of this run.

        A point selection and `--test` renumber the branches, so they get their own directory —
        otherwise law would match this run's job data against a differently-numbered one.
        """
        name = self.setup_name
        for patterns in (self.eras, self.points):
            if patterns:
                joined = ",".join(sorted(patterns))
                slug = re.sub(r"\W+", "", "".join(sorted(patterns)))[:24]
                name += f"_{slug}{hashlib.sha1(joined.encode()).hexdigest()[:6]}"
        if self.test > 0:
            name += f"_test{self.test}"
        return (self.__class__.__name__, name)

    def local_path(self, *path):
        parts = (self.ana_data_path(),) + self.store_parts() + path
        return os.path.join(*parts)

    def local_target(self, *path):
        return law.LocalFileTarget(self.local_path(*path))

    def remote_target(self, *path, fs=None):
        """A target on `fs` (default: `fs_default`). `path` is relative to the file system's base,
        as in FLAF — the base lives in the fs, not in the path."""
        fs = fs or get_fs()
        path = os.path.join(*path)
        if isinstance(fs, law.LocalFileSystem):
            return law.LocalFileTarget(path, fs=fs)
        return WLCGFileTarget(path, fs=fs)

    def prod_storage_name(self):
        """Top-level product directory of the *production* on `fs_default` (setup `output`)."""
        return self.prod_setup.get("output", self.setup_name)

    def storage_name(self):
        """Top-level product directory of this run.

        `--test` appends `_test`, so a short test run can never overwrite a production sample.
        """
        name = self.prod_storage_name()
        return f"{name}_test" if self.test > 0 else name

    def storage_path(self, *parts):
        """Path of a product relative to `fs_default`: <storage name>/<parts...>."""
        return os.path.join(self.storage_name(), *parts)

    def heartbeat_dir_path(self):
        """The one flat directory holding a flag per live job of this run, on `fs_watchdog`.

        Flat and per-run: the driver lists it once per interval whatever the job count, and a
        differently-narrowed run gets its own directory because it renumbers its branches. The
        storage name still prefixes it, so one watchdog endpoint can serve several productions
        and a `--test` run cannot be confused with the production it shadows.
        """
        cls, name = self.store_parts()
        return self.storage_path(HEARTBEAT_DIR, f"{cls}_{name}")

    def heartbeat_dir_uri(self):
        return self.remote_target(self.heartbeat_dir_path(), fs=get_watchdog_fs()).uri()

    def heartbeat_target(self, branch):
        """This branch's flag. Named by branch alone -- the driver maps it back through job_data."""
        return self.remote_target(
            self.heartbeat_dir_path(), str(branch), fs=get_watchdog_fs()
        )

    def staged_nano_target(self, era, point, version, seed):
        """The per-seed nano file `RunProd` stages for `NanoMergeTask` to consume.

        Deliberately not what `RunProd` declares as its output: the merge deletes this file, and
        an output that disappears is read as work to redo (see `produced_nano_target`).
        """
        name = self.process.point_name(point)
        return self.storage_target(
            "staging", f"nanoAOD_{version}", era, name, f"nano_{version}_{seed}.root"
        )

    def produced_nano_target(self, era, point, version, seed):
        """The record that a seed's nano file was produced -- `RunProd`'s actual output.

        `NanoMergeTask` deletes each staged nano file once it has merged and verified it, so the
        file's presence cannot say whether the seed ran: a resumed workflow found the outputs of
        every already-merged seed missing and resubmitted the whole era (law marks such jobs
        "initially missing task outputs"). Nothing deletes this record, so completeness survives
        the merge. To redo a seed on purpose, delete its record along with its nano file.
        """
        name = self.process.point_name(point)
        return self.storage_target(
            "produced", f"nanoAOD_{version}", era, name, f"nano_{version}_{seed}.json"
        )

    def merged_nano_target(self, era, point, version, group):
        """The merged nano file `NanoMergeTask` writes for one group of seeds."""
        name = self.process.point_name(point)
        return self.storage_target(
            f"nanoAOD_{version}", era, name, f"nano_{version}_{group}.root"
        )

    def _write_produced_record(self, era, point, version, seed, n_events):
        """Record that this seed's nano file exists, so its merge can safely delete the file."""
        record = {
            "era": era,
            "point": self.process.point_name(point),
            "version": version,
            "seed": seed,
            "events_requested": int(n_events),
            "staged": self.staged_nano_target(era, point, version, seed).uri(),
        }
        with self.produced_nano_target(era, point, version, seed).localize(
            "w"
        ) as out_local:
            with open(out_local.abspath, "w") as f:
                json.dump(record, f)

    def premix_target(self, era):
        """Where an era's premix file list lives on `fs_default`.

        Always the production area, also under `--test`: the list depends only on the era.
        """
        return self.remote_target(self.prod_storage_name(), "premix", f"{era}.txt")

    def gridpack_target(self, gridpack_name):
        """Where a monolithic gridpack tarball lives on `fs_default`.

        Always the production area, also under `--test`: a gridpack does not depend on the number
        of events, so a test run reuses the production one instead of regenerating it.
        """
        return self.remote_target(
            os.path.join(
                self.prod_storage_name(),
                "gridpacks",
                gridpack_name,
                gridpack_assembly.TARBALL_FILENAME,
            )
        )

    def gridpack_manifest_target(self, gridpack_name):
        """Where a split gridpack's `gridpack.yaml` manifest lives on `fs_default`."""
        return self.remote_target(
            os.path.join(
                self.prod_storage_name(),
                "gridpacks",
                gridpack_name,
                gridpack_assembly.MANIFEST_FILENAME,
            )
        )

    def gridpack_layer_target(self, layer_rel):
        """Where a staged gridpack layer archive lives under `<output>/gridpacks/` on `fs_default`."""
        norm = gridpack_assembly.normalize_rel_path(layer_rel, allow_parent=False)
        if norm is None:
            raise ValueError(f"invalid staged gridpack layer path: {layer_rel!r}")
        return self.remote_target(
            os.path.join(self.prod_storage_name(), "gridpacks", norm)
        )

    def gridpack_output(self, gridpack_name):
        """Output collection satisfied by either a staged split manifest or a monolithic tarball.

        `threshold=0.5` on 2 targets evaluates to an absolute threshold of 1, so `exists()` checks
        `manifest` first and returns True as soon as either target exists (both live in the same
        remote directory, so checking both costs at most one `gfal-ls` listing).
        """
        return law.TargetCollection(
            {
                "manifest": self.gridpack_manifest_target(gridpack_name),
                "tarball": self.gridpack_target(gridpack_name),
            },
            threshold=0.5,
        )

    def localize_gridpack(self, gp_input, work_dir, stack):
        """Return a local path to a ready-to-unpack gridpack archive for `RunProd`.

        For a split gridpack (`gridpack.yaml` on `fs_default`), downloads and checksum-verifies
        each layer and assembles an uncompressed `gridpack.tar` on the fly inside `work_dir`
        (CMSSW's `run_generic_tarball_cvmfs.sh` unpacks with `tar -xaf`). For a monolithic
        gridpack (`gridpack.tar.xz`), localizes the tarball directly.
        """
        if isinstance(gp_input, (law.TargetCollection, dict)):
            manifest_target = gp_input["manifest"]
            tarball_target = gp_input["tarball"]
        else:
            manifest_target = None
            tarball_target = gp_input

        if manifest_target is not None and manifest_target.exists():
            with manifest_target.localize("r") as local_manifest:
                manifest = gridpack_assembly.load_manifest(local_manifest.abspath)
            if not manifest.staged:
                raise ValueError(
                    f"staged manifest {manifest_target.path} must declare staged layer mappings"
                )
            assembled = os.path.join(work_dir, f"gridpack_{os.getpid()}.tar")
            with contextlib.ExitStack() as layer_stack:
                local_layers = []
                for layer in manifest.layers:
                    if layer.size is None or layer.sha256 is None:
                        raise ValueError(
                            f"staged manifest {manifest_target.path}: layer {layer.path!r} "
                            "must declare both size and sha256"
                        )
                    layer_target = self.gridpack_layer_target(layer.path)
                    local_layer = layer_stack.enter_context(
                        layer_target.localize("r")
                    ).abspath
                    gridpack_assembly.verify_layer(
                        local_layer,
                        expected_size=layer.size,
                        expected_sha256=layer.sha256,
                    )
                    local_layers.append(local_layer)
                gridpack_assembly.assemble_tarballs(
                    local_layers, assembled, compression="tar"
                )
            stack.callback(lambda p=assembled: os.path.exists(p) and os.remove(p))
            return assembled

        return stack.enter_context(tarball_target.localize("r")).abspath

    def storage_target(self, *parts):
        return self.remote_target(self.storage_path(*parts))

    def law_job_home(self):
        """Scratch directory for a task's intermediate files, and whether we own it.

        A batch job gets the one law prepared. A local run uses local disk -- `$DSPROD_SCRATCH` if
        set, else the system temp dir -- never `data/`: the production chain writes multi-GB
        intermediates there, and when `data/` sits on an EOS mount a transient failure to open one
        of them locally sends cmsRun to the xrootd fallback with a mangled path
        ("Opening relative path '?tried=' is disallowed"), losing the whole chain at the last step.
        """
        if "LAW_JOB_HOME" in os.environ:
            return os.environ["LAW_JOB_HOME"], False
        base = os.environ.get("DSPROD_SCRATCH") or tempfile.gettempdir()
        os.makedirs(base, exist_ok=True)
        return tempfile.mkdtemp(dir=base), True


class HTCondorWorkflowProxy(
    ResyncExistingBranchesProxy,
    StopOnMassInitialRetryProxy,
    law.htcondor.workflow.HTCondorWorkflowProxy,
):
    def __init__(self, *args, **kwargs):
        super(HTCondorWorkflowProxy, self).__init__(*args, **kwargs)
        if self.task.krenew > 0:
            self.kerberos_update = timed_call_wrapper(
                update_kerberos_ticket, self.task.krenew * 60 * 60, verbose=1
            )

    def poll(self):
        self.kerberos_update()
        super(HTCondorWorkflowProxy, self).poll()


class HTCondorWorkflow(law.htcondor.HTCondorWorkflow):
    # law copies parameter values from one task to another in `req()`, so a resource request would
    # otherwise leak into everything a task requires. `NanoMergeTask` (3 h, 1 CPU) forced its
    # `RunProd` requirement (24 h, 4 CPUs) to run in 3 h on a single core, and 91 % of a 3270-job
    # CRAB task was killed on walltime. Workflow <-> branch conversion passes `_skip_task_excludes`,
    # so a value given on the command line still reaches the branches of the task it was given for.
    #
    # The failure budget (`RunProd.retries` / `RunProd.tolerance`) leaks the same way, and worse:
    # `NanoMergeTask` carries law's defaults for both, so driving a production through the merge
    # handed `RunProd` `tolerance=0.0` -- one job out of retries then killing the whole run -- and
    # would silently drop a `--RunProd-retries` given on the command line.
    exclude_params_req = law.htcondor.HTCondorWorkflow.exclude_params_req | {
        "max_runtime",
        "memory",
        "crab_memory",
        "n_cpus",
        "retries",
        "tolerance",
    }

    max_runtime = law.DurationParameter(
        default=24.0,
        unit="h",
        significant=False,
        description="maximum runtime, default unit is hours",
    )
    n_cpus = luigi.IntParameter(
        default=1, significant=False, description="number of CPU slots"
    )
    memory = luigi.IntParameter(
        default=0,
        significant=False,
        description="memory per job in MB; 0 = CRAB's max(3000, 2500 * numCores)",
    )
    krenew = luigi.IntParameter(
        default=1, significant=False, description="call 'kinit -R' each krenew hours"
    )
    poll_interval = copy_param(law.htcondor.HTCondorWorkflow.poll_interval, 5)

    workflow_proxy_cls = HTCondorWorkflowProxy

    def htcondor_output_directory(self):
        return law.LocalDirectoryTarget(self.local_path())

    def htcondor_bootstrap_file(self):
        return os.path.join(self.ana_path(), "bootstrap.sh")

    def htcondor_job_config(self, config, job_num, branches):
        config.render_variables["analysis_path"] = self.ana_path()
        config.custom_content.append(
            ("requirements", '(TARGET.OpSysAndVer =?= "AlmaLinux9")')
        )
        config.custom_content.append(
            ("+MaxRuntime", int(math.floor(self.max_runtime * 3600)) - 1)
        )
        n_cpus = int(self.n_cpus)
        if n_cpus > 1:
            config.custom_content.append(("RequestCpus", n_cpus))
        # `memory` is deliberately NOT turned into a `RequestMemory` here. On CRAB the number is a
        # kill threshold, so it belongs at CRAB's ceiling; an HTCondor RequestMemory is a slot
        # reservation, so the same value would ask a 4-core CERN slot for 10 GB against the ~2 GB
        # per core the pool provisions, and restrict matching on a backend that works today. If it
        # is ever wanted here, the right value is the measured need, not the CRAB ceiling.

        log_path = os.path.abspath(os.path.join(self.ana_data_path(), "logs"))
        os.makedirs(log_path, exist_ok=True)
        config.custom_content.append(
            ("log", os.path.join(log_path, "job.$(ClusterId).$(ProcId).log"))
        )
        config.custom_content.append(
            ("output", os.path.join(log_path, "job.$(ClusterId).$(ProcId).out"))
        )
        config.custom_content.append(
            ("error", os.path.join(log_path, "job.$(ClusterId).$(ProcId).err"))
        )
        return config


class InstallCMSSW(Task, law.LocalWorkflow):
    """Install (once, on the shared AFS area) the CMSSW releases an era's production needs.

    Runs locally (installs into `soft/`, which HTCondor workers see via AFS); the releases depend on
    the era, so this is a per-era branch. Idempotent — env.sh guards each release with a .installed flag.
    """

    def create_branch_map(self):
        return dict(enumerate(self.prod_eras))

    def output(self):
        return self.local_target(f"{self.branch_data}.installed")

    def run(self):
        era = self.branch_data
        for arch, cmssw in cmssw_releases_for_era(self.conditions, era):
            print(f"InstallCMSSW[{era}]: installing {cmssw} ({arch})")
            ps_call(
                [f"bash {self.ana_path()}/env.sh install {arch} {cmssw}"],
                shell=True,
                verbose=1,
            )
        out = self.output()
        os.makedirs(os.path.dirname(out.path), exist_ok=True)
        out.touch()


class GridpackTask(Task):
    """Shared branch map and output location of the gridpack-providing tasks.

    Branches over *distinct* gridpacks, not points: several points can share one gridpack (e.g.
    the final states of X->HH->bbWW, where the Higgses leave the generator undecayed), and one
    branch per point would make them race on the same output.
    """

    def create_branch_map(self):
        return dict(enumerate(self.gridpack_points()))

    def gridpack_rel(self):
        """Path of this branch's gridpack inside the DSProdGridpacks store."""
        return self.process.gridpack_rel_path(self.branch_data)

    def output(self):
        return self.gridpack_output(self.process.gridpack_name(self.branch_data))


class ImportGridpack(GridpackTask, law.LocalWorkflow):
    """Stage a gridpack that the DSProdGridpacks store already has onto `fs_default`.

    Always local: it needs the git checkout and the Git-LFS server, neither of which a grid worker
    has. For a split gridpack (`gridpack.yaml`), shared layers are uploaded once under
    `<output>/gridpacks/_layers/<sha256>_<name>`, point-local overlays go under
    `<output>/gridpacks/<name>/`, and `gridpack.yaml` is published last so `RunProd` can assemble
    the final tarball on the fly. For a monolithic gridpack, `gridpack.tar.xz` is copied directly.
    It is complete — nothing to do — when the gridpack is already on `fs_default` or when the
    store does not have it, in which case `MakeGridpack` generates it instead.
    """

    def store_root(self):
        return gridpack_store.store_root(self.ana_path())

    def complete(self):
        if self.is_workflow():
            return super(ImportGridpack, self).complete()
        return self.output().exists() or not gridpack_store.contains(
            self.store_root(), self.gridpack_rel()
        )

    def run(self):
        root = self.store_root()
        rel = self.gridpack_rel()
        entry = gridpack_store.resolve(root, rel)
        if entry is None:
            raise RuntimeError(f"gridpack {rel} is not tracked in the gridpack store")
        if entry.kind == "monolithic":
            with self.output()["tarball"].localize("w") as out_local:
                if not gridpack_store.fetch_raw(
                    root, entry.layers[0], out_local.abspath
                ):
                    raise RuntimeError(
                        f"could not materialize {rel} from the gridpack store"
                    )
            return

        name = self.process.gridpack_name(self.branch_data)
        shared_set = set(entry.shared_layers)
        dir_prefix = entry.dir_rel + "/"
        staged_layers = []
        for layer_rel in entry.layers:
            sha, size = gridpack_store.layer_info(root, layer_rel)
            is_shared = layer_rel in shared_set
            local_sub = (
                layer_rel[len(dir_prefix) :]
                if not is_shared and layer_rel.startswith(dir_prefix)
                else None
            )
            staged_rel = gridpack_assembly.staged_layer_rel(
                layer_rel, name, sha, is_shared=is_shared, local_subpath=local_sub
            )
            layer_target = self.gridpack_layer_target(staged_rel)
            if not is_shared or not layer_target.exists():
                with layer_target.localize("w") as out_local:
                    if not gridpack_store.fetch_raw(root, layer_rel, out_local.abspath):
                        raise RuntimeError(
                            f"could not materialize layer {layer_rel} of {rel} "
                            "from the gridpack store"
                        )
            staged_layers.append(
                gridpack_assembly.LayerSpec(path=staged_rel, sha256=sha, size=size)
            )
        manifest_text = gridpack_assembly.dump_staged_manifest(staged_layers)
        with self.output()["manifest"].localize("w") as out_local:
            with open(out_local.abspath, "w", encoding="utf-8") as f:
                f.write(manifest_text)


class MakeGridpack(GridpackTask, HTCondorWorkflow, CrabWorkflow, law.LocalWorkflow):
    """Generate each *distinct* gridpack that neither `fs_default` nor the store already has.

    Importing from the store is `ImportGridpack`'s job and has run by the time this task decides
    what to submit, so a branch reaching `run()` really has to be generated.
    """

    max_runtime = copy_param(HTCondorWorkflow.max_runtime, 12.0)

    def workflow_requires(self):
        reqs = super(MakeGridpack, self).workflow_requires()
        reqs["store"] = ImportGridpack.req(self, workflow="local")
        return reqs

    def requires(self):
        return {
            "store": ImportGridpack.req(self, branch=self.branch, workflow="local"),
        }

    @with_heartbeat
    def run(self):
        # Generating on the grid is fine -- that is what submitting MakeGridpack does. What must
        # not happen is a *production* job quietly building its own gridpack after finding it
        # missing (often only because the worker cannot reach `fs_default`): that costs the
        # production slot ~1.5 h of MadGraph and the upload then fails from the same worker.
        # If the submitted task cannot be determined, allow it rather than block a legitimate run.
        family = self.get_task_family().rsplit(".", 1)[-1]
        submitted = submitted_task_family()
        if on_batch_node() and submitted not in (None, family):
            raise RuntimeError(
                f"gridpack '{self.process.gridpack_name(self.branch_data)}' is missing or "
                f"unreadable from fs_default, and this job was submitted to run {submitted}, not "
                f"{family}: a production job must not build a gridpack on its own slot. Submit "
                f"{family} itself -- it runs on the grid just as well -- or check that fs_default "
                "is reachable from the worker, then resubmit."
            )
        self._generate(self.process.gridpack(self.branch_data))

    def _generate(self, spec):
        """Render the process cards and run genproductions_scripts gridpack_generation.sh."""
        if spec.generator == "Powheg":
            return self._generate_powheg(spec)
        point = self.branch_data
        work_dir, is_tmp = self.law_job_home()
        try:
            cards_dir = os.path.join(work_dir, "cards")
            name = self.process.render_gridpack_cards(point, cards_dir)
            gen_bin = os.path.join(
                self.ana_path(), "genproductions_scripts", "bin", spec.generator
            )
            # gridpack_generation.sh reconstructs its Utilities path assuming the repo is named
            # `genproductions`; in genproductions_scripts that lookup fails. Make Utilities reachable
            # via the script's fallback (<bin>/Utilities) and pass PRODHOME explicitly (line 776
            # only defaults PRODHOME to pwd when unset). The gridpack is built in cwd (work_dir).
            util_link = os.path.join(gen_bin, "Utilities")
            if not os.path.exists(util_link):
                try:
                    os.symlink(os.path.join("..", "..", "Utilities"), util_link)
                except FileExistsError:
                    pass
            # gridpack_generation.sh sets up its OWN CMSSW and aborts if a CMSSW environment is
            # already active (it checks $CMSSW_BASE). On grid (CRAB) workers our env.sh sets up a
            # cvmfs CMSSW to provide python3.9 for law, so strip the CMSSW / SCRAM / python-
            # injection vars from the child env to give the script a clean shell. This is a no-op
            # on lxplus, where DSProd's env sets up no CMSSW.
            env = dict(os.environ, PRODHOME=gen_bin)
            for var in (
                "CMSSW_BASE",
                "CMSSW_VERSION",
                "CMSSW_RELEASE_BASE",
                "CMSSW_FWLITE_INCLUDE_PATH",
                "CMSSW_SEARCH_PATH",
                "CMSSW_DATA_PATH",
                "LOCALRT",
                "PYTHONPATH",
                "PYTHONHOME",
            ):
                env.pop(var, None)
            ps_call(
                [f"bash {gen_bin}/gridpack_generation.sh {name} {cards_dir}"],
                shell=True,
                cwd=work_dir,
                env=env,
                verbose=1,
            )
            tarballs = glob.glob(os.path.join(work_dir, f"{name}_*_tarball.tar.xz"))
            if not tarballs:
                raise RuntimeError(f"gridpack tarball not produced for {name}")
            with self.output()["tarball"].localize("w") as out_local:
                shutil.copy(tarballs[0], out_local.abspath)
        finally:
            if is_tmp:
                shutil.rmtree(work_dir, ignore_errors=True)

    def _generate_powheg(self, spec):
        """Build a POWHEG gridpack in this job: `run_pwg_condor.py -p f` (compile, grids,
        tarball) inside a `scram project` of the spec's release, in the cvmfs container of its OS.

        `run_pwg_condor.py` reports success whatever happened -- it ignores the status of the
        script it writes, which checks neither `pwhg_main` nor the patches -- so the tarball is
        accepted only once `check_powheg_gridpack` has looked inside it.
        """
        point = self.branch_data
        work_dir, is_tmp = self.law_job_home()
        try:
            name = self.process.render_gridpack_cards(
                point, os.path.join(work_dir, "cards")
            )
            # one directory per gridpack: a batch job may run several branches in one job home
            build = os.path.join(work_dir, f"powheg_{name}")
            gen_bin = os.path.join(
                self.ana_path(), "genproductions_scripts", "bin", "Powheg"
            )
            # copied, not linked: the container may not see the checkout, and the build would
            # otherwise leave its products in the submodule's working tree
            shutil.copytree(gen_bin, os.path.join(build, "Powheg"), symlinks=True)
            card = os.path.join(build, f"{name}.input")
            shutil.copy2(os.path.join(work_dir, "cards", f"{name}.input"), card)
            with open(os.path.join(build, "build_gridpack.sh"), "w") as f:
                f.write(powheg_build_script(spec, name))
            ps_call(
                [powheg_build_command(spec, "build_gridpack.sh")],
                shell=True,
                cwd=build,
                verbose=1,
            )
            src = os.path.join(build, spec.cmssw, "src")
            tarball = os.path.join(
                src, f"{spec.process}_{spec.scram_arch}_{spec.cmssw}_{name}.tgz"
            )
            check_powheg_gridpack(
                tarball, spec, card, os.path.join(src, f"run_full_{name}.log")
            )
            # stored as is under the store's fixed name: `run_generic_tarball_cvmfs.sh`
            # unpacks with `tar -xaf`, which reads the gzip payload whatever the file is called
            with self.output()["tarball"].localize("w") as out_local:
                shutil.copy(tarball, out_local.abspath)
        finally:
            if is_tmp:
                shutil.rmtree(work_dir, ignore_errors=True)


#: cvmfs container per OS of a SCRAM architecture (slc7 releases need el7)
POWHEG_CONTAINERS = {
    "slc7": "/cvmfs/cms.cern.ch/common/cmssw-el7",
    "el8": "/cvmfs/cms.cern.ch/common/cmssw-el8",
    "el9": "/cvmfs/cms.cern.ch/common/cmssw-el9",
}

#: lines of powheg.input that genproductions' createTarBall_template.sh rewrites on purpose
#: (placeholders, single-run mode, reweighting set-up), so they are not compared with the card
POWHEG_REWRITTEN_KEYS = (
    "numevts",
    "iseed",
    "withnegweights",
    "manyseeds",
    "parallelstage",
    "xgriditeration",
    "pdfreweight",
    "storeinfo_rwgt",
    "rwl_group_events",
    "lhapdf6maxsets",
    "rwl_file",
    "rwl_format_rwgt",
    "rwl_add",
)

#: what a working POWHEG gridpack holds (the central H gridpacks hold these and a few more)
POWHEG_GRIDPACK_MEMBERS = (
    "VERSION",
    "powheg.input",
    "pwg-rwl.dat",
    "pwg-stat.dat",
    "pwggrid.dat",
    "pwgubound.dat",
    "pwgxgrid.dat",
    "pwhg_main",
    "runcmsgrid.sh",
)


def powheg_build_script(spec, name):
    """The bash script that builds `name` inside the container (run from the build dir)."""
    source = spec.powheg_source
    return f"""set -eo pipefail
source /cvmfs/cms.cern.ch/cmsset_default.sh
export SCRAM_ARCH={spec.scram_arch}
scramv1 project CMSSW {spec.cmssw}
cd {spec.cmssw}/src
eval `scramv1 runtime -sh`
cp -rp ../../Powheg/. .
cp -p ../../{name}.input .
# POWHEG_SOURCE has no command-line switch; this copy is the only one edited
sed -i 's|^POWHEG_SOURCE = .*|POWHEG_SOURCE = "{source}"|' run_pwg_condor.py
grep -qx 'POWHEG_SOURCE = "{source}"' run_pwg_condor.py
python3 ./run_pwg_condor.py -p f -i {name}.input -m {spec.process} -f {name} -n 1000 -q none
"""


def powheg_build_command(spec, script):
    """Run `script` in the container of the spec's OS with a clean environment: the job's own
    CMSSW, LCG or python setup must not leak into the release the gridpack bakes in."""
    os_tag = spec.scram_arch.split("_")[0]
    if os_tag not in POWHEG_CONTAINERS:
        raise ValueError(f"no container for SCRAM_ARCH {spec.scram_arch!r}")
    home = os.environ.get("HOME", "/tmp")
    tmp = os.environ.get("TMPDIR", "/tmp")
    return (
        f"{POWHEG_CONTAINERS[os_tag]} --command-to-run /usr/bin/env -i HOME={home} "
        f"TMPDIR={tmp} PATH=/usr/bin:/bin bash {script}"
    )


def _powheg_active_lines(text):
    """{key: line} of the active (not commented) parameter lines of a powheg.input."""
    out = {}
    for line in text.splitlines():
        line = line.split("!")[0].strip()
        if line and not line.startswith("#"):
            out[line.split()[0]] = " ".join(line.split())
    return out


def check_powheg_gridpack(tarball, spec, card, build_log):
    """Refuse a POWHEG gridpack that is not what `spec` and `card` describe.

    Every failure of the build -- a missing source tarball, a failed patch, a `pwhg_main` that
    did not compile or that stopped in the grids -- still ends with `run_pwg_condor.py` exiting
    0, and most still produce a tarball. So the tarball is opened and checked for the files a
    working gridpack has, the POWHEG-BOX version, the release `runcmsgrid.sh` will set up, the
    card's parameters, and no JHUGen decay switched on behind the card's back.
    """
    problems = []
    if not os.path.exists(tarball):
        raise RuntimeError(f"POWHEG gridpack not produced: {tarball}")
    if os.path.exists(build_log):
        with open(build_log, errors="replace") as f:
            failed = [
                line.strip()
                for line in f
                if re.search(
                    r"Hunk #\d+ FAILED|hunks? FAILED|can't find file to patch", line
                )
            ]
        if failed:
            # quoted here: the build log goes with the job directory
            problems.append(f"a patch did not apply: {failed[:5]}")
    else:
        problems.append(f"build log {build_log} is missing")
    with tarfile.open(tarball, "r:*") as tar:
        members = {m.name[2:] if m.name.startswith("./") else m.name: m for m in tar}

        def read(member):
            return tar.extractfile(members[member]).read().decode(errors="replace")

        missing = [m for m in POWHEG_GRIDPACK_MEMBERS if m not in members]
        if missing:
            problems.append(f"missing {missing}")
        if "JHUGen.input" in members:
            problems.append("it carries a JHUGen.input, i.e. a JHUGen decay")
        if "VERSION" in members and read("VERSION").strip() != spec.powheg_source:
            problems.append(
                f"VERSION is {read('VERSION').strip()!r}, not {spec.powheg_source!r}"
            )
        if "runcmsgrid.sh" in members:
            script = read("runcmsgrid.sh")
            for expected in (
                f'process="{spec.process}"',
                f"scram_arch_version={spec.scram_arch}",
                f"cmssw_version={spec.cmssw}",
            ):
                if expected not in script:
                    problems.append(f"runcmsgrid.sh lacks {expected!r}")
        if "pwg-stat.dat" in members:
            xsec = re.search(
                r"total \(btilde\+remnants\) cross section in pb\s+(\S+)",
                read("pwg-stat.dat"),
            )
            try:
                positive = xsec is not None and float(xsec.group(1)) > 0
            except ValueError:
                positive = False
            if not positive:
                problems.append("pwg-stat.dat holds no positive total cross section")
        if "powheg.input" in members:
            packed = _powheg_active_lines(read("powheg.input"))
            with open(card) as f:
                wanted = _powheg_active_lines(f.read())
            for key in ("numevts", "iseed"):
                placeholder = {"numevts": "NEVENTS", "iseed": "SEED"}[key]
                if packed.get(key) != f"{key} {placeholder}":
                    problems.append(
                        f"powheg.input has {packed.get(key)!r} where runcmsgrid.sh needs the "
                        f"placeholder '{key} {placeholder}'"
                    )
            for key, line in wanted.items():
                if key not in POWHEG_REWRITTEN_KEYS and packed.get(key) != line:
                    problems.append(
                        f"powheg.input has {packed.get(key)!r} where the card has {line!r}"
                    )
            extra = sorted(set(packed) - set(wanted) - set(POWHEG_REWRITTEN_KEYS))
            if extra:
                problems.append(f"powheg.input sets {extra}, which the card does not")
    if problems:
        raise RuntimeError(f"POWHEG gridpack {tarball} refused: " + "; ".join(problems))


class CollectGridpacks(Task):
    """Collect the gridpacks this setup produced into the local DSProdGridpacks checkout.

    For each distinct gridpack of the setup:

    * already tracked by the store — nothing to do;
    * otherwise present on `fs_default` (so it was generated here) — download it into the store
      checkout together with a `README.md` recording how it was produced;
    * neither — reported as not produced yet.

    Nothing is committed: adding ~30 MB of Git-LFS content per gridpack stays a deliberate act, so
    the task ends by printing the `git add --sparse` / `commit` / `push` commands to run.
    """

    def output(self):
        return self.local_target("collected.json")

    def complete(self):
        # a collection step, not a product: re-run it whenever it is asked for
        return False

    def _readme(self, point, path, rel):
        """Provenance for a gridpack generated here (the store requires one per gridpack)."""
        name = self.process.gridpack_name(point)
        params = ", ".join(f"`{k}` = {v}" for k, v in sorted(point.params.items()))
        spec = self.process.gridpack(point)
        cards = os.path.relpath(
            spec.cards_template, os.path.join(self.ana_path(), "models")
        )
        repos = "\n".join(
            f"| {repo} | `{_git_head(os.path.join(self.ana_path(), sub))}` |"
            for repo, sub in (
                ("DSProd", ""),
                ("DSProdModels (`models/`)", "models"),
                ("genproductions_scripts", "genproductions_scripts"),
            )
        )
        models_commit = _git_head(os.path.join(self.ana_path(), "models"))
        if spec.generator == "Powheg":
            tool = (
                f"`genproductions_scripts/bin/Powheg/run_pwg_condor.py -p f` (POWHEG-BOX process "
                f"`{spec.process}`, source `{spec.powheg_source}`) in a `scram project` of "
                f"`{spec.cmssw}` / `{spec.scram_arch}`, the release its `runcmsgrid.sh` sets up "
                "at LHE time,"
            )
        else:
            tool = (
                f"`genproductions_scripts/bin/{spec.generator}/gridpack_generation.sh`"
            )
        return f"""# {name}

Point parameters: {params or "none"}.

## Origin

**Generated by DSProd** (setup `{self.setup_name}`) on {datetime.date.today().isoformat()}, with
{tool} from the cards in
[DSProdModels `{cards}`](https://github.com/cms-flaf/DSProdModels/tree/{models_commit}/{cards}).

Exact code it was produced with:

| repository | commit |
|---|---|
{repos}

| | |
|---|---|
| size | {os.path.getsize(path)} bytes |
| sha256 | `{gridpack_store.sha256sum(path)}` |
| collected from | `{self.gridpack_target(name).path}` on `fs_default` |
"""

    def run(self):
        root = gridpack_store.store_root(self.ana_path())
        if not gridpack_store.is_available(root):
            raise RuntimeError(
                f"the gridpack store is not checked out at {root}; run ./setup_gridpacks.sh"
            )

        rows, collected = [], []
        for point in self.gridpack_points():
            name = self.process.gridpack_name(point)
            rel = self.process.gridpack_rel_path(point)
            if gridpack_store.contains(root, rel):
                rows.append((name, "in store", rel))
                continue
            target = self.gridpack_target(name)
            if not target.exists():
                rows.append((name, "not produced", rel))
                continue
            dest = gridpack_store.local_path(root, rel)
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with target.localize("r") as inp:
                shutil.copy(inp.abspath, dest)
            readme = os.path.join(os.path.dirname(dest), "README.md")
            if not os.path.exists(readme):
                with open(readme, "w") as f:
                    f.write(self._readme(point, dest, rel))
            rows.append((name, "collected", rel))
            collected.append(rel)

        width = max(len(r[0]) for r in rows) if rows else 0
        print(f"\nGridpack store: {root}")
        for name, status, _ in rows:
            print(f"  {name:<{width}}  {status}")
        if collected:
            print(
                f"\n{len(collected)} gridpack(s) copied into the store. To commit them:\n"
            )
            for cmd in gridpack_store.git_add_hint(root, collected):
                print(f"  {cmd}")
            print(
                "\n`--sparse` is required: the store is checked out sparsely, and a plain "
                "`git add` skips the tarballs."
            )
        else:
            print("\nNothing new to commit.")

        self.output().parent.touch()
        self.output().dump(
            {
                "setup": self.setup_name,
                "store": root,
                "gridpacks": [{"name": n, "status": s, "path": p} for n, s, p in rows],
            },
            indent=2,
            formatter="json",
        )


class PremixFileList(Task, law.LocalWorkflow):
    """Resolve an era's premix pileup dataset to a file list, once, and store it on `fs_default`.

    `cmsDriver --pileup_input dbs:<dataset>` resolves the dataset with a DAS query *in the job*.
    That dataset holds ~38 000 files, and a production asks every job to look it up: at a few
    thousand concurrent jobs the queries start coming back empty, cmsDriver writes a config with no
    secondary input, and cmsRun dies with

        NoSecondaryFiles: RootEmbeddedFileSequence no input files specified for secondary input

    after the job has already produced its GEN-SIM. Resolving once here and passing the result as
    `filelist:` gives every job exactly what a successful DAS query would have, with no per-job
    lookup. Always local: a worker is the last place that query should run.
    """

    def create_branch_map(self):
        eras = [
            era
            for era in self.prod_eras
            if premix_dataset_for_era(self.conditions, era)
        ]
        return dict(enumerate(eras))

    def output(self):
        return self.premix_target(self.branch_data)

    def run(self):
        era = self.branch_data
        dataset = premix_dataset_for_era(self.conditions, era)
        family = self.get_task_family().rsplit(".", 1)[-1]
        if on_batch_node() and submitted_task_family() not in (None, family):
            raise RuntimeError(
                f"the premix file list for {era} is missing from fs_default, and resolving it "
                f"needs a DAS query that must not run on a worker. Submit {family} (or any task "
                "that requires it) from a machine with dasgoclient, then resubmit."
            )
        _, out, _ = ps_call(
            [f'dasgoclient -query="file dataset={dataset}"'],
            shell=True,
            catch_stdout=True,
            verbose=1,
        )
        files = [
            line.strip() for line in out.splitlines() if line.strip().endswith(".root")
        ]
        if not files:
            raise RuntimeError(
                f"DAS returned no files for the premix dataset {dataset}"
            )
        print(f"PremixFileList[{era}]: {len(files)} files from {dataset}")
        with self.output().localize("w") as out_local:
            with open(out_local.abspath, "w") as f:
                f.write("\n".join(files) + "\n")


class RunProd(Task, HTCondorWorkflow, CrabWorkflow, law.LocalWorkflow):
    """Fused GEN->NANO production for one (era, point, seed); stages one nano per version."""

    max_runtime = copy_param(HTCondorWorkflow.max_runtime, 24.0)
    # 4 cores. Measured over a finished 4800-job era: the median job runs 7.07 h on two cores and
    # 4.38 h on four, i.e. 17.5 core-hours against 14.1, so +24 % core-hours for -38 % wall clock.
    # It buys throughput, not a shorter tail -- the slowest 1 % of jobs run at cpu/wall 0.28 and
    # barely move (p99 1.07x). The cores are earning it: over 600 jobs the median CPU efficiency
    # is 85 % of four cores (mean 82 %, i.e. 3.27 busy), 91 % of jobs above 70 %. One core is not
    # an option either way -- the single-threaded chain peaked at 3042 MB against CRAB's 3000 MB
    # single-core ceiling.
    n_cpus = copy_param(HTCondorWorkflow.n_cpus, 4)

    # 10000 MB is CRAB's ceiling at four cores, max(3000, 2500 * numCores) -- the largest
    # submittable value, not a preference, and asking for less is strictly worse. CRAB enforces
    # maxMemoryMB by removing the job (exit 50660) and never retries it, DSProd does not escalate
    # memory on retry, and the peak repeats on every attempt, so a clipped branch is a dead branch
    # and one dead branch ends the workflow on `acceptance`. Measured 4-thread peak of the payload
    # is 5404 MB (the DIGI+premix+HLT step; peak RSS ~ 2503 + 743 per stream), the 4-core p99 over
    # 594 jobs is 6018 and the worst job ever recorded anywhere in this production is 8811.
    memory = copy_param(HTCondorWorkflow.memory, 10000)

    # 10 attempts per job: law submits a job once and then resubmits it `retries` times, so the
    # budget a branch really burns is `retries + 1`. (It then offers the exhausted job to the
    # submission step one last time and ignores whatever that job reports, so the number of CRAB
    # jobs is one higher again; only the budgeted attempts decide when a branch counts as failed.)
    # A budget of four was set when the cost of an attempt -- one 7.1 h generation at the median --
    # looked like the thing to economise on. What the 2026-09 Run3_2023BPix production showed is
    # that the budget is spent on a *sequence* of independently broken sites, not on one: 295 of
    # its 301 branches that failed more than once failed at two or more different sites, ~30 % of
    # all attempts failed, and three sites failed 93-98 % of everything sent to them. Four
    # attempts is then a coin-flip whether a branch escapes the broken sites before it runs out,
    # which is how 34 branches of 16000 were written off while nothing was wrong with any of them.
    # Ten makes that vanishingly unlikely, and costs nothing at all for a branch that succeeds --
    # only a branch that is genuinely dead pays, and it pays in wall clock nobody is waiting for
    # (`tolerance` keeps the production running past it, and the quarantine now escalates, so the
    # sites that spend a budget are held out for longer and longer).
    retries = copy_param(HTCondorWorkflow.retries, 9)
    # ... and 5 % of the branches may end up out of attempts without stopping the run (law reads
    # a tolerance at or below 1 as a fraction, so a production of fewer than 20 branches is still
    # ended by its first dead branch and needs an absolute `--RunProd-tolerance 2`). law's
    # default of 0.0 means the FIRST branch to burn its budget raises `tolerance exceeded` and
    # takes a multi-day production with it, 4799 finished jobs and all -- and with a 45-minute
    # retry release window and 56 % of failures arriving in under 6 min, a bad site can spend
    # several of a branch's attempts in an afternoon. Only a branch that burns the whole budget
    # counts here, which a failing site rarely produces on its own (one host failed 258 of 3270
    # jobs and nearly all of them succeeded on a retry elsewhere), so 5 % is room for the unlucky
    # ones; a production that is broken everywhere still stops on its own, since every one of its
    # branches is out of attempts by then.
    #
    # `acceptance` stays at law's 1.0, and that -- not `tolerance` -- is what forbids a silently
    # short sample: the run keeps going past a failed branch, but once no job is left to finish,
    # law reports `acceptance of N not reached` and the workflow fails. Rerunning it resubmits
    # exactly the failed branches with a fresh budget (law keeps `_job_retries` in memory only).
    tolerance = copy_param(HTCondorWorkflow.tolerance, 0.05)

    def create_branch_map(self):
        # a seed that cannot be placed -- too many threads, too many jobs, or overlapping LHE
        # seed ranges on a shared gridpack -- is refused here, at submission, rather than in
        # every job of the production
        if int(self.n_cpus) > run_step.LHE_SEED_STRIDE:
            raise ValueError(
                f"--n-cpus {self.n_cpus}: a job may run at most {run_step.LHE_SEED_STRIDE} "
                "threads, the LHE seeds reserved per job"
            )
        for era in self.prod_eras:
            if era in self.conditions and "LHEGS" in self.conditions[era].get(
                "prod_steps", ()
            ):
                lhegs_threads = int(
                    run_step.resolve_step_params(self.conditions, era, "LHEGS").get(
                        "nThreads", self.n_cpus
                    )
                )
                if lhegs_threads > run_step.LHE_SEED_STRIDE:
                    raise ValueError(
                        f"{era}/LHEGS nThreads {lhegs_threads}: a job may run at most "
                        f"{run_step.LHE_SEED_STRIDE} threads, the LHE seeds reserved per job"
                    )
        # validate across the entire setup (not only the --eras/--points slice) so a collision
        # with another era or point sharing a gridpack is caught before submission
        selected_jobs = {
            (era, self.process.point_name(point)): point.n_jobs(era)
            for era in self.prod_eras
            for point in self.prod_points
        }
        run_step.validate_lhe_seeds(
            _setup_lhe_seed_intervals(
                self.process, self.prod_setup["eras"], self.all_points, selected_jobs
            )
        )
        return dict(enumerate(runprod_branches(self.prod_eras, self.prod_points)))

    def workflow_requires(self):
        # `req_different_branching` and not `req`: these branch over gridpacks and eras, not over
        # seeds, and law copies `branches` through `req()`. `--branches 10:20` then asked for
        # gridpacks 10-19 while seed 10 needs gridpack 0, so the requirement was satisfied by a
        # workflow that never builds the gridpack those seeds need, and it dropped the premix list
        # of every era outside the range. law skips `branches` (and `acceptance`, `pilot`,
        # `tolerance`) here unless they are passed explicitly.
        reqs = {
            "voms": CreateVomsProxy.req(self),
            "cmssw": InstallCMSSW.req_different_branching(self, workflow="local"),
            "gridpack": MakeGridpack.req_different_branching(self),
        }
        premix = PremixFileList.req_different_branching(self, workflow="local")
        if premix.get_branch_map():
            reqs["premix"] = premix
        return reqs

    def requires(self):
        era, pi, _ = self.branch_data
        # MakeGridpack branches over distinct gridpacks, so map this point to its gridpack branch
        gp_branch = self.gridpack_index()[
            self.process.gridpack_name(self.prod_points[pi])
        ]
        reqs = {
            "voms": CreateVomsProxy.req(self),
            "cmssw": InstallCMSSW.req(
                self, branch=self.prod_eras.index(era), workflow="local"
            ),
            "gridpack": MakeGridpack.req(self, branch=gp_branch),
        }
        premix = PremixFileList.req(self, workflow="local")
        eras_with_premix = list(premix.get_branch_map().values())
        if era in eras_with_premix:
            reqs["premix"] = PremixFileList.req(
                self, branch=eras_with_premix.index(era), workflow="local"
            )
        return reqs

    def output(self):
        era, pi, seed = self.branch_data
        point = self.prod_points[pi]
        return {
            v: self.produced_nano_target(era, point, v, seed)
            for v in self.era_nano_versions(era)
        }

    @with_heartbeat
    def run(self):
        # `NanoMergeTask` requires only the seeds of the groups it merges, so a merge job whose
        # seed is not produced yet would run this 7 h chain inside a 3 h merge slot, on the
        # merge's single core, and lose it on walltime. Same reasoning as `MakeGridpack`: if the
        # submitted task cannot be determined, allow it rather than block a legitimate run.
        era, pi, seed = self.branch_data
        family = self.get_task_family().rsplit(".", 1)[-1]
        submitted = submitted_task_family()
        if on_batch_node() and submitted not in (None, family):
            raise RuntimeError(
                f"seed {seed} of {self.process.point_name(self.prod_points[pi])} ({era}) is not "
                f"produced yet, and this job was submitted to run {submitted}, not {family}: a "
                f"{submitted} job must not generate a sample on its own slot. Produce that "
                "seed first, or check that fs_default is readable from the worker, which is the "
                "other way its record can look missing."
            )
        point = self.prod_points[pi]
        fragment = self.process.gen_fragment(point, era)
        n_evt = point.events_per_job
        work_dir, is_tmp = self.law_job_home()
        try:
            with contextlib.ExitStack() as stack:
                gridpack = self.localize_gridpack(
                    self.input()["gridpack"], work_dir, stack
                )
                premix = self.input().get("premix")
                premix_list = (
                    stack.enter_context(premix.localize("r")).abspath
                    if premix
                    else None
                )
                miniaod = run_step.run_chain(
                    self.conditions,
                    era,
                    self.prod_setup.get("first_step"),
                    "MINIAOD",
                    seed,
                    n_evt,
                    work_dir,
                    gridpack=gridpack,
                    fragment_path=fragment,
                    n_threads=int(self.n_cpus),
                    pileup_filelist=premix_list,
                    lhe_seed=run_step.lhe_seed(
                        era, self.process.point_name(point), point.params, seed
                    ),
                )
                for version in self.era_nano_versions(era):
                    nano_out = run_step.run_nano(
                        self.conditions,
                        era,
                        version,
                        seed,
                        n_evt,
                        work_dir,
                        miniaod,
                        n_threads=int(self.n_cpus),
                    )
                    with self.staged_nano_target(era, point, version, seed).localize(
                        "w"
                    ) as out_local:
                        shutil.copy(nano_out, out_local.abspath)
                    # only once the nano file is on storage, so a record never outlives a
                    # missing file
                    self._write_produced_record(era, point, version, seed, n_evt)
        finally:
            if is_tmp:
                shutil.rmtree(work_dir, ignore_errors=True)


class NanoMergeTask(Task, HTCondorWorkflow, CrabWorkflow, law.LocalWorkflow):
    """Merge a group of per-seed nano files into one, then drop the staged inputs (FLAF-friendly)."""

    max_runtime = copy_param(HTCondorWorkflow.max_runtime, 3.0)

    # `haddnano` is single-threaded, so `n_cpus` stays 1 and HTCondor is still asked for one CPU --
    # but a one-core CRAB job may not ask for more than 3000 MB, and this merge has peaked at
    # 4254 MB and taken 5 memory kills (exit 50660) at the 2500 MB a one-core request used to
    # produce. 5000 MB is the smallest value that covers it, and CRAB sells memory only in
    # per-core units, so asking for it raises `numCores` to 2 for the CRAB submission alone. The
    # cost is one idle core on a short job; the alternative is a request no value can make safe.
    memory = copy_param(HTCondorWorkflow.memory, 5000)

    #: `_runprod_index`, held on the workflow and shared by all of its branch tasks
    _runprod_index_cache = None

    def create_branch_map(self):
        fpm = int(self.prod_setup.get("files_per_merge", 20))
        branches = {}
        bid = 0
        for era in self.prod_eras:
            for pi, point in enumerate(self.prod_points):
                seeds = list(range(1, point.n_jobs(era) + 1))
                for version in self.era_nano_versions(era):
                    for group, group_seeds in merge_groups(seeds, fpm):
                        branches[bid] = (era, pi, version, group, group_seeds)
                        bid += 1
        return branches

    def _runprod_index(self):
        """(era, point index, seed) -> `RunProd` branch id, built once per merge workflow.

        Every merge branch needs the numbering of the *whole* production to locate its own seeds,
        and law instantiates one task per branch: built per branch, that is the 16000-entry
        `runprod_branches` list of a BPix era rebuilt for each of the era's 320 groups, in every
        `requires()` call luigi makes on each of them. The workflow instance holds the single
        copy -- a branch task shares its parameters (`exclude_params_workflow` is only `branch`),
        so its numbering is the same one.
        """
        if self.is_branch():
            return self.as_workflow()._runprod_index()
        if self._runprod_index_cache is None:
            self._runprod_index_cache = {
                bd: i
                for i, bd in enumerate(
                    runprod_branches(self.prod_eras, self.prod_points)
                )
            }
        return self._runprod_index_cache

    def workflow_requires(self):
        # The whole generation stage, deliberately: merging waits for `RunProd` to finish.
        #
        # Merging each group as its own 50 seeds land is what 169 of the 192 complete-but-unmerged
        # Run3_2023BPix groups asked for, and law cannot express it. `workflow_requires()` IS the
        # proxy's `requires()`, so any edge here blocks the whole merge; a per-seed
        # `req(branch=n)` is a *branch* task, which luigi runs in-process rather than on the
        # batch system; and a per-group `req_different_branching(branches=...)` is a narrowed
        # *workflow*, so every group would carry its own submission -- 192 CRAB tasks for one era.
        # The fix belongs in law (chunked dependencies for remote submission), not in a workaround
        # here, so this waits.
        #
        # `req_different_branching` and not `req` because law copies `branches` through `req()`:
        # `--branches 5` on the merge asked for *RunProd* branch 5 rather than for the 50 seeds of
        # merge group 5.
        return {"runprod": RunProd.req_different_branching(self)}

    def requires(self):
        era, pi, _, _, seeds = self.branch_data
        idx = self._runprod_index()
        return {seed: RunProd.req(self, branch=idx[(era, pi, seed)]) for seed in seeds}

    def output(self):
        era, pi, version, group, _ = self.branch_data
        return self.merged_nano_target(era, self.prod_points[pi], version, group)

    def _check_contracted_inputs(self, version, seeds):
        """Refuse a group whose seeds were not all produced at the same job size.

        `events_per_job * files_per_merge` is a contract -- one merged file per 50 000 events, to
        match the HLepRare skims -- and the only check the merge otherwise makes is
        `n_out == sum(n_in)`, which a group of mixed sizes satisfies because it is self-consistent.
        A sample re-produced at a different `events_per_job` would therefore merge quietly into
        files of the wrong size. The `produced/` records carry the size each seed was asked for,
        so compare those. `--test` produces a single short job on purpose and is exempt.

        The requested size is the right thing to compare because it is what the seeds were asked
        for; that they delivered it is guaranteed at the source, by the per-step check in
        `run_step.assert_step_events`, and re-checked on the merged file below.
        """
        if self.test > 0:
            return
        wanted = int(self.prod_setup["events_per_job"])
        # the records `RunProd` declares for these seeds, not a second path built by hand
        records = self.input()
        sizes = {}
        for seed in seeds:
            target = records[seed][version]
            try:
                requested = int(target.load(formatter="json")["events_requested"])
            except Exception as exc:
                raise RuntimeError(
                    f"cannot read the produced record of seed {seed} at {target.path}, so the "
                    f"job size of this merge group cannot be checked: {exc}"
                )
            sizes.setdefault(requested, []).append(seed)
        odd = {size: s for size, s in sizes.items() if size != wanted}
        if odd:
            shown = "; ".join(
                f"seed {', '.join(map(str, s[:4]))}{' ...' if len(s) > 4 else ''}: {size}"
                for size, s in sorted(odd.items())
            )
            raise RuntimeError(
                f"this merge group mixes job sizes: the setup asks for {wanted} events per job, "
                f"but {shown} events. Merging it would produce a file that is not "
                f"{wanted * int(self.prod_setup.get('files_per_merge', 20))} events. Re-produce "
                "the odd seeds at the setup's size, or delete their `produced/` records."
            )

    def _check_staged_inputs(self, era, point, version, seeds):
        """The group's staged nano files, or an error naming every seed that has to run again.

        Their `produced/` records are what the `RunProd` requirement provides, and a record is
        trusted: it is what lets a merge delete the files it consumed. So a staged file that is
        gone while its record stands is unrecoverable here, and the operator's next move is to
        re-produce exactly those seeds -- which is why they are all named. A message quoting one
        of three sends them back to the job logs for the other two (2026-09-15).
        """
        staged = [self.staged_nano_target(era, point, version, seed) for seed in seeds]
        missing = [(seed, t) for seed, t in zip(seeds, staged) if not t.exists()]
        if missing:
            shown = ", ".join(str(seed) for seed, _ in missing[:12])
            more = f" and {len(missing) - 12} more" if len(missing) > 12 else ""
            raise RuntimeError(
                f"{len(missing)} of {len(staged)} staged nano files of this merge group are "
                f"gone -- seeds {shown}{more}, e.g. {missing[0][1].uri()} -- although their "
                "seeds are recorded as produced. Either this group was merged before and its "
                "merged file was removed, or the storage lost them; either way those seeds have "
                "to run again, which means deleting their `produced/` records (e.g. "
                f"{self.produced_nano_target(era, point, version, missing[0][0]).uri()}). "
                "`law run PruneProducedRecords` finds and deletes exactly such records for a "
                "whole production."
            )
        return staged

    @with_heartbeat
    def run(self):
        era, pi, version, _, seeds = self.branch_data
        vparams = run_step.resolve_step_params(
            self.conditions, era, "NANO", version=version
        )
        # the RunProd requirement provides the `produced/` records, not the files themselves
        point = self.prod_points[pi]
        staged = self._check_staged_inputs(era, point, version, seeds)
        self._check_contracted_inputs(version, seeds)
        work_dir, is_tmp = self.law_job_home()
        try:
            with contextlib.ExitStack() as stack:
                local_ins = [
                    stack.enter_context(t.localize("r")).abspath for t in staged
                ]
                with self.output().localize("w") as out_local:
                    run_step.hadd_nano(
                        run_step.merge_params(vparams),
                        out_local.abspath,
                        local_ins,
                        work_dir,
                    )
                    # one invocation for the merged file and all of its inputs: entering the
                    # nano release dominates the counting, so a 50-input group counted file by
                    # file spent ~10 min of its 3 h slot before anything had been verified
                    counts = run_step.count_events(
                        vparams, [out_local.abspath] + local_ins, work_dir
                    )
                    n_out, n_in = counts[0], sum(counts[1:])
                    if n_out != n_in:
                        raise RuntimeError(
                            f"nano merge entry mismatch: merged {n_out} != sum inputs {n_in}"
                        )
                    contracted = int(self.prod_setup["events_per_job"]) * len(seeds)
                    if self.test == 0 and n_out != contracted:
                        # the inputs agree with each other and with what they were asked for, so
                        # a merged file of another size means events were lost in the merge
                        raise RuntimeError(
                            f"this merged file holds {n_out} events, not the {contracted} its "
                            f"{len(seeds)} seeds were produced for"
                        )
            # merged output uploaded and verified -> remove the staged per-seed inputs
            for t in staged:
                t.remove()
        finally:
            if is_tmp:
                shutil.rmtree(work_dir, ignore_errors=True)


class BackfillProducedRecords(Task, law.LocalWorkflow):
    """Write the `produced/` records of seeds that ran before those records existed.

    `RunProd` used to declare the staged nano file itself as its output, so a production whose
    files `NanoMergeTask` had already merged and deleted looked entirely unproduced, and a
    restart resubmitted every seed of the era. The records fix that going forward; this task
    reconstructs them for work that is already done, from what is on storage:

      * a merged file accounts for the whole group of seeds behind it -- the merge writes it only
        after checking that its entry count equals the sum of its inputs, and deletes the inputs
        only after that;
      * a staged nano file that is still there accounts for its own seed.

    Existing records are left alone, so this is safe to re-run; delete a branch's
    `backfill.done` flag to make it list storage again. One branch per (era, point, version) keeps
    the listings small and lets the branches run in parallel.
    """

    def create_branch_map(self):
        branches = {}
        bid = 0
        for era in self.prod_eras:
            for pi, _ in enumerate(self.prod_points):
                for version in self.era_nano_versions(era):
                    branches[bid] = (era, pi, version)
                    bid += 1
        return branches

    def output(self):
        era, pi, version = self.branch_data
        name = self.process.point_name(self.prod_points[pi])
        return self.storage_target(
            "produced", f"nanoAOD_{version}", era, name, "backfill.done"
        )

    upload_threads = luigi.IntParameter(
        default=16,
        significant=False,
        description="records to upload at once; each upload is a remote round trip, so this is "
        "latency-bound and worth raising on a slow endpoint",
    )

    @staticmethod
    def _names(dir_target):
        """File names in a remote directory, empty when it does not exist yet."""
        try:
            return set(dir_target.listdir())
        except Exception:
            return set()

    def run(self):
        era, pi, version = self.branch_data
        point = self.prod_points[pi]
        fpm = int(self.prod_setup.get("files_per_merge", 20))
        seeds = list(range(1, point.n_jobs(era) + 1))

        name = self.process.point_name(point)

        # Three listings instead of a remote stat per seed. An era has 16000-28000 seeds per nano
        # version, and at one round trip each the stats alone ran for hours -- long enough that
        # the first real migration had to be finished out of band.
        have_records = self._names(
            self.produced_nano_target(era, point, version, 1).parent
        )
        have_staged = self._names(
            self.staged_nano_target(era, point, version, 1).parent
        )
        have_merged = self._names(
            self.merged_nano_target(era, point, version, 0).parent
        )

        merged_seeds = set()
        for group, group_seeds in merge_groups(seeds, fpm):
            if f"nano_{version}_{group}.root" in have_merged:
                merged_seeds.update(group_seeds)

        todo, skipped, staged_seen = [], 0, 0
        for seed in seeds:
            if f"nano_{version}_{seed}.json" in have_records:
                skipped += 1
                continue
            if seed in merged_seeds:
                pass
            elif f"nano_{version}_{seed}.root" in have_staged:
                staged_seen += 1
            else:
                continue
            todo.append(seed)

        # ... and the writes in parallel, for the same reason
        if todo:
            with ThreadPoolExecutor(max_workers=self.upload_threads) as pool:
                list(
                    pool.map(
                        lambda seed: self._write_produced_record(
                            era, point, version, seed, point.events_per_job
                        ),
                        todo,
                    )
                )
        written = len(todo)

        print(
            f"BackfillProducedRecords[{era}/{name}/{version}]: {written} records written "
            f"({len(merged_seeds)} seeds covered by merged files, {staged_seen} by a staged "
            f"file), {skipped} already present, {len(seeds)} seeds in total"
        )
        with self.output().localize("w") as out_local:
            with open(out_local.abspath, "w") as f:
                f.write(f"{written} written, {skipped} present, {len(seeds)} seeds\n")


class PruneProducedRecords(Task):
    """Delete the `produced/` records of seeds whose nano file is gone and unaccounted for.

    A record says a seed's nano file exists, and `NanoMergeTask` trusts it: that is what lets the
    merge delete the staged files it consumed without the next run reading the whole era as
    unproduced. When a staged file goes missing anyway -- storage lost it, or a hand removed it --
    the record outlives it, and the only symptom is a merge that fails on every attempt with
    "N of 50 staged nano files of this merge group are gone". Three groups of the Run3_2022EE
    production sat like that on 2026-09-15, each missing exactly one file of fifty.

    The repair is to make those seeds run again, i.e. to delete their records; doing it by hand
    means composing remote paths from a CRAB log. This finds them instead, for a whole production
    at once, so the next merge is not the thing that discovers the second one.

    A record is stale only when **nothing** accounts for its seed:

      * a merged file covering the seed's group accounts for it -- this is the normal state after
        a merge, and by far the most common one;
      * a staged nano file accounts for its own seed.

    It reports by default and deletes only with `--prune`, because the cost of a wrong deletion is
    a seed re-produced from scratch. Deliberately NOT a workflow, unlike the backfill: law's local
    workflow yields its branches as dynamic dependencies, luigi re-runs the workflow once they
    finish and re-checks each branch, so a task that must stay re-runnable -- `complete` always
    False -- is scheduled again on every pass and never ends. A live production hit exactly that,
    wave after wave, and an in-memory "already checked" flag cannot fix it either, because luigi
    runs each branch in its own process. A plain task is run once and marked done whatever its
    completeness says, and the next `law run` checks again. The work is remote listings, so it is
    parallelised with threads (`--threads`) rather than with luigi workers.
    """

    prune = luigi.BoolParameter(
        default=False,
        description="delete the stale records; without it they are only reported",
    )
    max_stale_fraction = luigi.FloatParameter(
        default=0.5,
        significant=False,
        description="refuse to prune a point whose stale share exceeds this -- such a share is "
        "a storage or configuration fault rather than lost files",
    )
    remove_threads = luigi.IntParameter(
        default=16,
        significant=False,
        description="records to delete at once; each one is a remote round trip",
    )

    threads = luigi.IntParameter(
        default=8,
        significant=False,
        description="(era, point, version) units to check at once; the work is remote listings, "
        "so this is latency-bound",
    )

    #: records deleted by the last `run()` of this instance, which is how `ProductionTask` learns
    #: whether anything has to be produced again
    n_pruned = 0

    def complete(self):
        """Never done: records go stale again, and a repair that refuses to re-run is a trap.

        Safe here only because this is a plain task -- see the class docstring for what happened
        when it was a workflow. luigi marks a task done after running it unless
        `check_complete_on_run` is set, which it is not.
        """
        return False

    def output(self):
        return []

    def run(self):
        units = [
            (era, pi, version)
            for era in self.prod_eras
            for pi, _ in enumerate(self.prod_points)
            for version in self.era_nano_versions(era)
        ]
        failures, dropped = [], []

        def check(unit):
            try:
                dropped.append(self._check_and_prune(*unit))
            except Exception as exc:
                # every unit is reported before any of them stops the run: an operator repairing a
                # production wants the whole picture, not the first point that would not list
                failures.append((unit, exc))

        with ThreadPoolExecutor(max_workers=int(self.threads)) as pool:
            list(pool.map(check, units))
        self.n_pruned = sum(dropped)

        if failures:
            shown = "; ".join(
                f"{era}/{self.process.point_name(self.prod_points[pi])}/{version}: {exc}"
                for (era, pi, version), exc in failures[:3]
            )
            more = f" ... and {len(failures) - 3} more" if len(failures) > 3 else ""
            raise RuntimeError(
                f"{len(failures)} of {len(units)} (era, point, version) could not be checked, so "
                f"nothing was pruned for them: {shown}{more}"
            )

    @staticmethod
    def _names(dir_target):
        """File names in a remote directory, telling "not there" from "could not be read".

        `BackfillProducedRecords` may read an unreadable directory as empty -- the worst that does
        is write a record that is already there. Here the same shortcut would read "nothing is
        staged and nothing is merged" out of one failed listing and delete every record of the
        point, i.e. re-produce an era because a storage endpoint blinked.

        A failed listing no longer reads as an empty one -- `gfal_ls_checked` retries and then
        raises, and only gfal's own "no such file or directory" counts as absence -- so `exists()`
        would no longer answer a blink with "no". It is still not what this asks, for a second
        reason: it answers an unknown file from a cached listing of its directory, so it can be as
        old as the cache allows, and the evidence wanted here is a *successful* listing of the
        parent that does not carry this directory, taken now. `listdir()` gives exactly that, and
        when even it cannot be read the error propagates: refusing to prune costs another merge
        attempt, pruning wrongly costs an era.
        """
        try:
            return set(dir_target.listdir())
        except Exception:
            # Climbing, because a young production has no merged tree at all: the point's
            # directory is missing and so is the era's above it. Absence is established by the
            # first ancestor that answers and does not carry the branch below it; an ancestor that
            # cannot be read is evidence of nothing, so the climb passes over it and the original
            # error is raised when nothing answers at all.
            child, parent, climbed = dir_target, _parent_of(dir_target), 0
            while parent is not None and climbed < _absence_climb_limit:
                try:
                    names = set(parent.listdir())
                except Exception:
                    child, parent, climbed = parent, _parent_of(parent), climbed + 1
                    continue
                if child.basename in names:
                    raise
                return set()
            raise

    def _check_and_prune(self, era, pi, version):
        """One (era, point, version): how many records were deleted (none, unless `--prune`)."""
        point = self.prod_points[pi]
        name = self.process.point_name(point)
        fpm = int(self.prod_setup.get("files_per_merge", 20))
        seeds = list(range(1, point.n_jobs(era) + 1))

        # Three listings rather than a stat per seed, as in the backfill: an era carries 16000+
        # seeds per nano version and a remote round trip each runs for hours.
        #
        # The ORDER matters, and staged before merged is the safe one. A merge uploads its merged
        # file and only then deletes the staged inputs it consumed, so a group that merges while
        # this is listing can be missed by the staged listing -- but its merged file was already
        # there when the merged listing runs, and the seeds are accounted for. The reverse order
        # would read both as absent and call the group stale.
        have_records = self._names(
            self.produced_nano_target(era, point, version, 1).parent
        )
        have_staged = self._names(
            self.staged_nano_target(era, point, version, 1).parent
        )
        have_merged = self._names(
            self.merged_nano_target(era, point, version, 0).parent
        )

        merged_seeds = set()
        for group, group_seeds in merge_groups(seeds, fpm):
            if f"nano_{version}_{group}.root" in have_merged:
                merged_seeds.update(group_seeds)

        recorded = [s for s in seeds if f"nano_{version}_{s}.json" in have_records]
        stale = [
            s
            for s in recorded
            if s not in merged_seeds and f"nano_{version}_{s}.root" not in have_staged
        ]
        where = f"PruneProducedRecords[{era}/{name}/{version}]"
        if not stale:
            print(f"{where}: nothing stale among {len(recorded)} records")
            return 0

        shown = ", ".join(map(str, stale[:12]))
        more = f" and {len(stale) - 12} more" if len(stale) > 12 else ""
        fraction = len(stale) / len(recorded)
        if fraction > float(self.max_stale_fraction):
            raise RuntimeError(
                f"{where}: {len(stale)} of {len(recorded)} records have neither a staged nor a "
                f"merged file ({fraction:.0%}, above max_stale_fraction "
                f"{float(self.max_stale_fraction):.0%}) -- seeds {shown}{more}. A share that "
                "large is a storage or configuration fault, not lost files: check that the "
                "staging area is readable and that this is the production you mean, then raise "
                "--max-stale-fraction if the records really are all stale."
            )
        if not self.prune:
            print(
                f"{where}: {len(stale)} of {len(recorded)} records are stale -- seeds "
                f"{shown}{more}. Re-run with --prune to delete them, after which those seeds "
                "are produced again."
            )
            return 0

        def drop(seed):
            # `silent=False`, or a removal that failed is simply reported as done: the target's
            # default silences the gfal error and returns False, and an operator repairing a
            # production during an incident would be told the records are gone, relaunch the
            # merge, and meet the same failure again
            self.produced_nano_target(era, point, version, seed).remove(silent=False)

        with ThreadPoolExecutor(max_workers=self.remove_threads) as pool:
            list(pool.map(drop, stale))
        print(
            f"{where}: {len(stale)} stale record(s) deleted -- seeds {shown}{more}. Those seeds "
            "will be produced again on the next RunProd."
        )
        return len(stale)


class ProductionTask(Task):
    """Produce, repair what the storage lost, merge -- one command for a whole production.

    The three steps are what an operator runs by hand, in the order that makes the middle one worth
    having. A `produced/` record whose staged nano file has been lost is invisible until the merge
    of its group runs, and then that group fails on every attempt: on 2026-09-15 three groups of the
    Run3_2022EE production sat like that, one lost file of fifty each, and the reason was legible
    only in a CRAB job's stdout. Checking the records *before* the merge turns each of them into a
    seed that is simply produced again.

    The repair is preventive rather than reactive because luigi cannot express the other order: a
    task whose dynamic dependency **fails** is never re-run (`luigi/worker.py`, `_run_get_new_deps`
    hands incomplete requirements to the scheduler and returns), so there is no point at which
    "merge, and prune if it failed" could do the pruning. A file lost after this has swept
    therefore still fails its merge branch, and running the same command again repairs and finishes
    it -- which is why the failure message says exactly that.

    Deliberately a plain task rather than a workflow, like `PruneProducedRecords` and for the same
    reason: a law local workflow re-checks its branches on every pass and a never-complete branch is
    rescheduled for ever. Here completeness is the merged files themselves, so a finished production
    is a no-op and an interrupted one resumes where it stopped.

    The repair is bounded by `max_repairs`, counted on this instance: luigi re-executes `run()` from
    the top on every pass but keeps the same task instance. That holds only while the task runs in
    this process, so the configurations where it would not -- more than one worker, or a worker
    timeout -- are refused rather than silently degraded (`_require_one_process`).
    """

    # a plain Parameter would be worse than useless here: law resolves an unrecognised `workflow`
    # to the first workflow class in the MRO, so `--backend CRAB` would send a whole wave to the
    # local HTCondor pool without a word
    backend = luigi.ChoiceParameter(
        default="crab",
        choices=("crab", "htcondor", "local"),
        var_type=str,
        significant=False,
        description="backend the production and merge run on",
    )
    max_repairs = luigi.IntParameter(
        default=2,
        significant=False,
        description="produce/repair rounds this run may take before giving up; 0 skips the "
        "repair entirely. Storage that keeps losing files is a fault to fix, not something to "
        "keep producing into",
    )

    #: repair rounds this instance has taken; see `run`
    _rounds = 0

    def _produce(self):
        return RunProd.req(self, workflow=self.backend)

    def _require_one_process(self):
        """Refuse the configurations in which the repair bound would not hold.

        `max_repairs` is counted on this task instance, and luigi keeps one instance per parameter
        set only while it runs the task in *this* process. It stops doing that with more than one
        worker, and also when a worker timeout is set, since either makes every task run in a
        subprocess (`luigi/worker.py`, `TaskProcess.use_multiprocessing`). The count would restart
        on every pass, in exactly the case the bound exists for -- storage that keeps losing files
        -- and a safety bound that quietly degrades is worse than one that refuses.

        Only when there is a count to keep. `--max-repairs 0` turns the repair off, and then
        several workers are simply how a `--backend local` production runs its branches in
        parallel, which is what the rest of the documentation tells an operator to do.

        What this reads is the command line and the configuration, which is what `law run` uses. An
        embedding script calling `luigi.build(workers=n)` would not be seen -- deliberately: the
        tests drive the task that way, and reading the build argument instead would refuse them.
        """
        if int(self.max_repairs) <= 0:
            return
        core = luigi.interface.core()
        timeout = luigi.worker.worker().timeout or self.worker_timeout
        if int(core.workers) > 1 or timeout:
            raise RuntimeError(
                "ProductionTask keeps its repair count in memory, and luigi runs a task in its "
                f"own process when workers > 1 (here {core.workers}) or a worker timeout is set "
                f"(here {timeout}), which would restart that count on every pass. Either run it "
                "with the default single worker and no --worker-timeout, or -- for a local "
                "production, where --workers is what runs the branches in parallel -- pass "
                "--max-repairs 0 to turn the repair off and run `law run PruneProducedRecords` "
                "yourself before and after."
            )

    def _merge(self):
        return NanoMergeTask.req(self, workflow=self.backend)

    def complete(self):
        """The merged files are the production's product, so they are what "done" means."""
        return self._merge().complete()

    def output(self):
        return []

    def run(self):
        self._require_one_process()
        yield self._produce()
        # luigi re-executes this generator from the top after every dependency batch, so the last
        # pass would otherwise sweep the storage once more for nothing. Asking the merge first
        # costs nothing -- luigi checks it anyway -- and it is what ends the sequence.
        if int(self.max_repairs) > 0 and not self._merge().complete():
            pruned = self._repair()
            if pruned:
                # the bound is checked here, not before the sweep: a round that finds nothing is
                # the normal way out, and refusing to merge because of the count alone would
                # strand a production that is in fact repaired
                if self._rounds >= int(self.max_repairs):
                    raise RuntimeError(
                        f"{pruned} record(s) whose staged file is gone were still being found "
                        f"after {self._rounds} repair round(s). Each round produces those seeds "
                        "again, so this is storage losing files about as fast as they can be "
                        "replaced rather than something to keep producing into: check the "
                        "storage, then run this again (or raise --max-repairs if the losses "
                        "really are finite)"
                    )
                self._rounds += 1
                # exactly the pruned seeds are incomplete now, so this submits only those
                yield self._produce()
        yield self._merge()

    def _repair(self):
        """Delete the records whose staged file is gone, and report how many.

        Called inline, not yielded: `PruneProducedRecords` never reports itself complete -- records
        go stale again tomorrow -- so a dependency on it would come back unmet on every pass. It is
        driver-side work (three remote listings per point and version), and it is idempotent, which
        it has to be: luigi re-executes `run()` from the top after every dependency batch.
        """
        pruner = PruneProducedRecords.req(self, prune=True)
        pruner.run()
        if pruner.n_pruned:
            print(
                f"ProductionTask: {pruner.n_pruned} record(s) whose staged file was gone have "
                "been deleted; producing those seeds again before merging"
            )
        return pruner.n_pruned
