"""Per-process customization interface.

Each physics process (e.g. X->HH->bbWW) ships a `ProcessCustomization` subclass that
knows how to turn a compact process configuration into concrete production points, where its
gridpack lives in the store (and how to generate it if absent), and how to render the CMSSW gen
fragment. Everything process-specific lives here; the law tasks stay generic.
"""

import math
import os
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Optional

#: the cards a MadGraph5_aMCatNLO model keeps in its `cards_template` directory
MADGRAPH_CARDS = (
    "proc_card.dat",
    "run_card.dat",
    "customizecards.dat",
    "extramodels.dat",
)

#: generators `MakeGridpack` can build a gridpack with (the `genproductions_scripts/bin` names)
GENERATORS = ("MadGraph5_aMCatNLO", "Powheg")


@dataclass
class GridpackSpec:
    """How to *generate* the gridpack when it is not already available in the store.

    `MakeGridpack` builds it with `genproductions_scripts/bin/<generator>` from the cards the
    process renders (`render_gridpack_cards`); `cards_template` records where those cards live and
    `card_files` which files it must hold.

    * `MadGraph5_aMCatNLO` runs `gridpack_generation.sh`, which picks its own release;
    * `Powheg` runs `run_pwg_condor.py -p f` (compile, grids and tarball in one job) inside a
      `scram project` of `cmssw` / `scram_arch` -- the release `runcmsgrid.sh` then sets up at LHE
      time too -- in the cvmfs container of that architecture's OS, for the POWHEG-BOX `process`
      from the source tarball `powheg_source` (`POWHEG_SOURCE` of `run_pwg_condor.py`).
    """

    generator: str = "MadGraph5_aMCatNLO"
    cards_template: str = ""
    card_files: tuple = MADGRAPH_CARDS
    process: str = ""
    powheg_source: str = ""
    scram_arch: str = ""
    cmssw: str = ""

    def __post_init__(self):
        if self.generator not in GENERATORS:
            raise ValueError(
                f"generator {self.generator!r} is not one MakeGridpack can build with: "
                f"{GENERATORS}"
            )
        if self.generator == "Powheg":
            missing = [
                key
                for key in ("process", "powheg_source", "scram_arch", "cmssw")
                if not getattr(self, key)
            ]
            if missing:
                raise ValueError(f"a Powheg GridpackSpec needs {missing}")


@dataclass
class Point:
    """A concrete production unit: one physics point of one process."""

    process: str  # registry key of the owning ProcessCustomization, e.g. "X_HH"
    name: str  # canonical storage name, e.g. "GluGlutoRadiontoHHto2B2Vto2B2L2Nu_M-800"
    params: dict = field(
        default_factory=dict
    )  # process parameters (mass, spin, channel, ...)
    #: events to produce **per era**, {era: n}. An era that is missing produces nothing, so one
    #: setup covers every era instead of one setup per era.
    events_total: dict = field(default_factory=dict)
    events_per_job: int = 0

    def n_events(self, era):
        """Events to produce for `era` (0 when this point is not produced there)."""
        return int(self.events_total.get(era, 0))

    def n_jobs(self, era):
        """Number of production jobs (seeds) for `era`."""
        n = self.n_events(era)
        if n <= 0 or self.events_per_job <= 0:
            return 0
        return math.ceil(n / self.events_per_job)


def events_per_era(value, eras):
    """Normalize a setup's `events_total` into `{era: n}`.

    Accepts a scalar (the same number in every era) or a mapping. An unknown era is an error
    rather than a silent zero — a typo there would produce nothing at all.
    """
    if isinstance(value, dict):
        unknown = sorted(set(value) - set(eras))
        if unknown:
            raise ValueError(
                f"events_total refers to era(s) {unknown} that the setup does not produce; "
                f"eras are {list(eras)}"
            )
        return {era: int(value.get(era, 0)) for era in eras}
    return {era: int(value) for era in eras}


class ProcessCustomization(ABC):
    #: registry key; every concrete subclass must set a unique, non-empty name
    name: Optional[str] = None

    @abstractmethod
    def enumerate_points(self, process_cfg: dict) -> "list[Point]":
        """Expand the process configuration (e.g. a mass scan) into concrete points."""

    @abstractmethod
    def gridpack(self, point: Point, era: str = None) -> GridpackSpec:
        """Return how to *generate* this point's gridpack (used only when it is not already
        available in the DSProdGridpacks store). `MakeGridpack` calls it without an era.
        """

    @abstractmethod
    def gen_fragment(self, point: Point, era: str = None) -> str:
        """Return the path of the CMSSW gen fragment for this point/era. DSProd links it into the
        release by its file name, so the name must be unique across all models."""

    # ---- optional overrides -------------------------------------------------
    def point_name(self, point: Point) -> str:
        return point.name

    def gridpack_name(self, point: Point) -> str:
        """Name of the gridpack (channel-independent; the resonance mass etc. live in it)."""
        return self.point_name(point)

    def gridpack_rel_path(self, point: Point, era: str = None) -> str:
        """Canonical path of this point's gridpack inside the DSProdGridpacks store, relative
        to the `gridpacks` submodule root. `MakeGridpack` imports it from here if present
        and otherwise generates it. Override to mirror the model's own directory convention.
        """
        return os.path.join(self.name, self.gridpack_name(point), "gridpack.tar.xz")

    def render_gridpack_cards(self, point: Point, out_dir: str) -> str:
        """Render the genproductions input cards for `point` into out_dir (generate mode), and
        return NAME. Default: unsupported.

        * MadGraph5_aMCatNLO: `<NAME>_proc_card.dat` / `_run_card.dat` / `_customizecards.dat` /
          `_extramodels.dat`, NAME being the proc_card `output` name;
        * Powheg: `<NAME>.input`, the POWHEG-BOX input card; NAME also names the build folder.
        """
        raise NotImplementedError(f"{self.name} does not support gridpack generation")

    def xsec(self, point: Point) -> Optional[float]:
        return None

    def filter_efficiency(self, point: Point) -> Optional[float]:
        return None

    def validate(self, point: Point) -> None:
        """Optional per-point sanity check; raise on invalid configuration."""
