# Processes

Everything process-specific in DSProd lives in a **process customization module**. The tasks stay
generic; a module teaches DSProd how to turn a compact process configuration into concrete
production points, how to obtain each point's gridpack, and how to render the CMSSW gen fragment.

The interface — the `ProcessCustomization` abstract base class — lives in DSProd itself
(`dsprod/processes/base.py`). The **models** (plugins + cards + fragments) live in a separate
submodule, [DSProdModels](https://github.com/cms-flaf/DSProdModels), mounted at `models/`.
That tree is **content, not a Python package** — it has no `__init__.py` anywhere; DSProd loads each
`plugin.py` straight from its path. Two models ship: `models/X_HH/` — resonant X→HH with
MadGraph5_aMCatNLO, the bbWW and bbττ final states supplied as gen fragments, one setup each — and
`models/H/` — single Higgs boson with POWHEG, gluon fusion and VBF, decayed to μμ by the fragment.

## The interface

A process module subclasses `ProcessCustomization`, sets a unique `name`, and implements three
required methods:

```python
from dsprod.registry import register_process
from dsprod.processes.base import ProcessCustomization, Point, GridpackSpec


@register_process
class MyProcess(ProcessCustomization):
    name = "My_Process"   # the prod_setup `process:` key

    def enumerate_points(self, process_cfg: dict) -> list[Point]:
        """Expand the setup's `points:` (e.g. a mass scan) into concrete Point objects."""

    def gridpack(self, point: Point, era: str = None) -> GridpackSpec:
        """Return how to *generate* the gridpack (used only when it is not already stored)."""

    def gen_fragment(self, point: Point, era: str = None) -> str:
        """Render the CMSSW gen fragment for this point/era and return its path."""
```

The `@register_process` decorator registers the class under its `name`. `get_process(name)`
walks the models tree, loads every `plugin.py`, and then resolves the name from any
[production setup](prod-setups.md).

### Gridpacks: locate-or-generate

A point never names its gridpack. Its canonical location in the
[DSProdGridpacks](https://gitlab.cern.ch/cms-flaf/DSProdGridpacks) store comes from
`gridpack_rel_path(point)`: [`ImportGridpack`](../concepts/tasks.md) copies it to `fs_default` if
the store has it, and `MakeGridpack` generates it otherwise. So the plugin provides two things:

- **where the gridpack lives** — override `gridpack_rel_path(point, era)` to return the path
  (relative to the `gridpacks` store) following
  `<process>/<generator>/<comEnergy>/<pdf>/<production_mode>/<gridpack-name>/gridpack.tar.xz`
  (mirroring the model layout with the LHAPDF set name after `<comEnergy>`). Plugins resolve the
  `<pdf>` level through a `pdf(point, era=None)` method (checked in `validate(point)` and used by
  `gridpack_rel_path(point, era)`), while cards remain under `<comEnergy>/cards/<production_mode>/`
  because the PDF set is a card parameter. A store directory may hold either a monolithic
  `gridpack.tar.xz` or a split `gridpack.yaml` manifest referencing shared `_shared/` base layers
  plus a per-point `overlay.tar.xz` — `dsprod.gridpack_store` resolves both transparently from the
  same `gridpack_rel_path`, so plugins stay independent of whether a gridpack is split. The first
  path level names the **hard process the gridpack contains** — which is what the model is named
  after too: if the decays are applied by the gen fragment, one gridpack serves every final state,
  so `X_HH` stores under `X_HH/` and shares the tarball across all of them;
- **how to generate it** — `gridpack()` returns a `GridpackSpec` naming the generator,
  `cards_template` (where the cards live) and `card_files` (which files must be there), and
  `render_gridpack_cards(point, out_dir)` writes the point's cards into `out_dir` and returns
  their `NAME`:

    | generator | `GridpackSpec` | `render_gridpack_cards` writes |
    |---|---|---|
    | `MadGraph5_aMCatNLO` | `generator`, `cards_template` (`card_files` defaults to the four cards) | `<NAME>_proc_card.dat`, `_run_card.dat`, `_customizecards.dat`, `_extramodels.dat` |
    | `Powheg` | also `card_files=("powheg.input",)`, `process` (the POWHEG-BOX process), `powheg_source` (the POWHEG-BOX source tarball), `scram_arch` and `cmssw` (the release to build in) | `<NAME>.input` |

    A `Powheg` spec without the build fields is refused when it is made; how `MakeGridpack`
    builds each is in [Tasks](../concepts/tasks.md#importgridpack-and-makegridpack).

### Optional overrides

`point_name`, `gridpack_name`, `gridpack_rel_path`, `xsec`, `filter_efficiency`, and `validate`
have sensible defaults and can be overridden when a process needs them.

A plugin lives in the `models` submodule and imports DSProd's framework classes, so it is
usable only inside a DSProd checkout (not as a standalone library). It resolves its cards and
fragment relative to its own location (`os.path.dirname(__file__)`), so a model is self-contained.

## Model layout

Inside `models`, models are organized by **process → generator → center-of-mass energy**,
with the energy as the *last* level so the plugin and the process/generator tooling above it are
shared across energies. For `X_HH`:

```
models/                                 (the DSProdModels submodule, mounted at models/)
└── X_HH/                               # process (matches the plugin name)
    ├── README.md                       # process docs + links to the original sources
    ├── filters/                        # (optional) final-state filters, shared across generators/energies
    └── MadGraph5_aMCatNLO/             # generator (matches genproductions_scripts/bin + GridpackSpec.generator)
        ├── plugin.py                   # the ProcessCustomization, @register_process (shared across energies)
        ├── scripts/                    # (optional) prodcard-generation scripts (e.g. parametrized in mX)
        ├── models/                     # (optional) custom generator models, when not centrally available
        └── 13p6TeV/                    # center-of-mass energy (LAST level)
            ├── cards/                  # genproductions cards, one directory per production mode
            │   └── <production_mode>/   # proc_card, run_card, customizecards, extramodels (POWHEG: powheg.input)
            └── fragments/              # CMSSW gen fragments — one per final state
```

Model directories and the names inside them follow the **DAS tokens** of the central samples the
model reproduces (`GluGlutoRadiontoHHto2B2Vto2B2JLNu_M-800` → production mode `GluGlutoRadion`,
final state `2B2JLNu`), so a setup point reads like the dataset it produces.

Only `plugin.py`, `cards/`, a gen fragment, and the READMEs are required; `filters/`, `scripts/`,
and `models/` appear only when a model needs them. The plugin resolves its energy-specific inputs
via `com_energy(era)`, its gridpack store PDF level via `pdf(point, era)`, and fills in the
per-point values (mass, …) when it renders the cards.

DSProd links a fragment into the CMSSW release **by its file name** (`run_step._link_fragment`),
reusing an existing link of that name without a word, and the releases are shared by every model,
so fragment file names must be unique across models. When a fragment depends on more
than the final state — the `H` fragments set the Higgs mass (`25:m0`) and differ between gluon
fusion and VBF — the file name carries that too (`GluGluH_2Mu_M-115.py`).

DSProd **walks this tree and loads every `plugin.py`**, so a model becomes available simply by
adding its directory — there is no central registration list, and no `__init__.py`, to edit.

## Adding a process

In the [DSProdModels](https://github.com/cms-flaf/DSProdModels) repository:

1. Create `<process>/<generator>/` with a `plugin.py` — a `ProcessCustomization` subclass
   decorated with `@register_process` and a unique `name`.
2. Add a `<process>/<generator>/<comEnergy>/` folder with the `cards/` and the `fragments/` for
   each energy you produce, and document the process in `<process>/README.md`.

Then in DSProd, write a [production setup](prod-setups.md) with `process: <name>` and its
`points:`, and advance the `models` submodule pointer. No task code changes — the graph is
generic.
