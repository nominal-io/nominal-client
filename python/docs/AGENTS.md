# Documentation site

- Writing rules for pages and docstrings come from the `nominal-docs` skill. See the root [AGENTS.md](../../AGENTS.md).
- This file covers this site's folders, build commands and layout.
- Call the library the "Nominal Python Client", or "the client" after first use. Call the section under `ref/` "Reference", the name of its tab, not "SDK reference".

## Contents

- [Build](#build)
- [Layout](#layout)
- [Guides](#guides)
- [Examples](#examples)
- [Reference](#reference)
  - [Pages and navigation](#pages-and-navigation)
  - [Core topics](#core-topics)
  - [Members and tables](#members-and-tables)
  - [Links](#links)
- [Docstring rendering](#docstring-rendering)

## Build

- `just build-docs` builds `python/docs/_build/dirhtml` and fails on warnings, including in CI.
- `just serve-docs` previews at http://127.0.0.1:8000. It watches pages, examples, docstrings and included files.
- Both commands start by removing generated reference pages and HTML.
- `serve-docs` then rebuilds only the pages a change affects. Restart it after editing `_ext/` or `_templates/`.
- The `docs` dependency group needs Python >=3.12. uv picks a compatible interpreter and may recreate an older project environment. The client still supports Python >=3.11.
- Autodoc imports the live-video bindings. Linux builds need the GStreamer runtime; the Ubuntu docs job installs `libgstreamer-plugins-bad1.0-0`.
- Docstring and signature rendering tests: `uv run --all-packages --all-extras --group docs pytest python/docs/_tests --no-cov`.
- Reference-link script tests: `node --test python/docs/_tests/reference-links.test.mjs` (Node 22, no npm dependencies).

## Layout

- Pages are Markdown in `src/`, parsed by MyST. Sphinx config is `conf.py`; `nominal-sphinx-theme` supplies the styling.
- `src/index.md` declares guide, example, reference and project navigation.
- Header tabs: Guides, Examples and Reference. The sidebar shows only the active tab.
  - `examples/` pages belong to Examples, `ref/` pages to Reference, everything else to Guides.
  - Keep each captioned root toctree within one section.
- Keep retired public URLs in `src/redirects.txt`. `sphinxext.rediraffe` builds the redirects, keeping query strings and section anchors. The entries record moved URLs, not an API inventory.
- `_static/custom.css` keeps recordings within the content column. The shared theme owns all other styling.

## Guides

- Guides live in `src/guides/`. Keep their images, recordings and downloadable data there too.
- `guides/glossary.md` defines each concept once, with a link to the guide that covers it in detail.
  Link a concept on first use in a page with the `{term}` role, for example ``{term}`datasets <dataset>` ``.
  Add a glossary entry for a new concept rather than define it in another page.
  `_ext/glossary_tips.py` shows the first paragraph of each definition in a hover box on its `{term}` links,
  so keep that paragraph self-contained and put the "See" link in a second paragraph.
- Each guide runs from the top. Guides whose code needs a client include `_snippets/connect-the-client.md` before their first section, instead of repeating install, API key or connection steps.
- Link each class or method on first mention in a section with `{py:meth}` and similar roles, so readers reach the reference.
- Reusable prose goes in `src/guides/_snippets/`, code fragments in `src/guides/_snippets/code/`. Include them with MyST `{include}` and `{literalinclude}`. Partials are excluded from page discovery.
- MyST colon fences support nested admonitions and Sphinx Design tabs, dropdowns and cards. Outer directives need more colons than nested ones.
- `{video}` embeds local recordings or remote URLs.
  - Local recordings go through Sphinx's download collector, which copies them and warns on missing files.
  - `:loop:` plays muted like a GIF. Without it, the player shows controls.

## Examples

- Examples are MyST Markdown notebooks in `src/examples/`. The build runs them; `nb_execution_mode = "cache"` re-runs only changed notebooks.
- A notebook has `kernelspec` and a Jupytext `format_name: myst` header in its front matter. The optional `icon` key names an octicon for its card.
- The `{example-gallery}` directive in `src/examples/index.md` comes from `_ext/examples.py`. It lists each notebook in the folder as a card, titled from its first `#` heading. The `examples/*` glob in the root `src/index.md` toctree lists every page in the folder in the sidebar.
- `just notebook` opens `src/examples/` in JupyterLab with the client and the `docs` group installed. Open a notebook with **Open With → Jupytext Notebook**; saving writes back to its `.md` file.
- `just fix-format-notebooks` formats notebook code with ruff, through Jupytext, at 85 columns so it fits the page. CI runs `just check-format-notebooks`.
- `src/examples/jupytext.toml` keeps the `icon` key and drops version stamps when Jupytext rewrites a notebook's front matter.
- Do numerical work in examples with numpy arrays, not the `math` module or Python loops. Notebook-only dependencies, such as numpy and matplotlib, belong in the `docs` dependency group.

## Reference

### Pages and navigation

- Reference pages live in `src/ref/` and use native `autosummary`, with templates in `_templates/autosummary/`.
- Members come from Python exports. Don't maintain member lists or generated source pages.
- Generated files are ignored by Git and the preview watcher: the exceptions overview (`src/ref/exceptions.rst`), detail pages (`src/ref/generated/`) and summary fragments (`src/ref/_summaries/`).
  - The sidebar shows only the exceptions overview. Its template splits errors and warnings, without a member list.
  - Summary fragments are excluded from page discovery. Only the Markdown landing page belongs in the sidebar.
- New reference pages need an entry in the root `index.md` toctree.
- Integrations and Experimental pages are listed directly under captioned root toctrees.
  - Their folder indexes stay as standalone overview pages for existing links, with ordinary `{doc}` links and `orphan` metadata.
  - Leave toctrees out of those overviews, so a missing sidebar entry fails the strict build.

### Core topics

- Core, timestamp, experiment and integration pages include native module summaries from `src/ref/_summaries/`.
  - Their module entries live in `autosummary.rst`.
  - Sphinx finds members from `__all__` when present, otherwise from public local definitions.
  - Packages with `__all__` need no `:imported-members:` option.
- Core's landing page links to authored topic pages, with only Core in the sidebar.
- `core_topic_modules` in `conf.py` assigns defining modules to topics.
  - Each topic includes its section of the Core summary, combining the modules' public package exports into one set of tables.
  - Internal owning modules may contribute public exports. Implementation helpers and the `nominal.core.exceptions` shim stay out.
  - The strict build rejects unassigned or repeated exports.
- Keep topic prose in its Markdown page, not in generator hooks or module docstrings.
- Topic pages tell readers to import from `nominal.core`.
- Legacy standalone-video objects keep reference targets for existing links but are left out of the topic directory.
- Timestamp and Ibis pages render module docstrings above the API reference. Their seeds use `module-summary-no-prose.rst` so the tables don't repeat that prose.

### Members and tables

- Classes, enums and functions get detail pages. All reference pages share one table template.
- Constants and type aliases get compact tables with values and linked type definitions.
  - `conf.py` reads the native module seed to supply enum names, constant values and type aliases as template data.
  - Alias discovery includes explicit `TypeAlias` annotations, including aliases of concrete types. Sphinx formats definitions with `restify`.
  - Constant rows come from `__all__` or Sphinx's documented local attributes, so imported implementation constants stay out.
  - Explicit `autodata` directives cover imported type aliases and constants that `automodule` omits.
  - Don't put implementation type variables in the reference.
- Class pages list attributes and properties first, then methods alphabetically.
  - Dataclass fields follow declaration order, including inherited fields, with properties after them.
  - Methods and attributes render on their class's detail page.
- `_ext/reference_presentation.py`:
  - Uses Sphinx contents flags to leave attributes and aliases out of navigation, keeping their bodies and link targets.
  - Shows unquoted dataclass annotations in constructor signatures when `autodoc_typehints` puts types there; with `"description"`, signatures show names and defaults only.
  - Omits `repr=False` fields from constructors and reference bodies, using dataclass metadata, and `_`-prefixed fields from constructor signatures.

### Links

- Canonical targets keep defining object names alongside public import names, without registering implementation modules.
- `py:data` targets keep their links without a second definition block.
- The Core directory includes a hidden, HTML-only autosummary table without a toctree. Sphinx resolves its links to detail pages and type-alias tables.
- `_static/reference-links.js` uses those links to forward missing class and member fragments.
  - It keeps query strings and leaves existing on-page targets alone.
  - It doesn't duplicate builder paths or output filenames.

## Docstring rendering

- nominal-sphinx-theme's `nominal_sphinx_theme.docstring_fences` extension converts fenced blocks before Napoleon parses sections. For CLI help, it hooks sphinx-click's description event. `_tests/test_docstring_fences.py` checks it against this repo's docstrings' conventions.
