# AGENTS.md

## Project map

BESS Atlas imports the German MaStR bulk XML into DuckDB and publishes a static Astro explorer for battery storage registrations. Run commands from the repository root.

| Area | Start here |
| --- | --- |
| XML import, schema and paths | [etl.py](src/marktstammdatenregister/etl.py), [paths.py](src/marktstammdatenregister/paths.py), and the bundled XSD archive |
| BESS query, exports and static assembly | [data.py](src/marktstammdatenregister/data.py), [export_bess.py](src/marktstammdatenregister/export_bess.py), and [build_static_site.py](src/marktstammdatenregister/build_static_site.py) |
| Optional local analysis app | [streamlit_app.py](src/marktstammdatenregister/streamlit_app.py) |
| Atlas markup, styles and interactions | [index.astro](site/src/pages/index.astro), [atlas.css](site/src/styles/atlas.css), and [app.js](site/src/scripts/app.js) |
| Dataset parsing, filters, totals and CSV | [data.js](site/src/scripts/data.js) and [data.test.js](tests/frontend/data.test.js) |
| Product and visual direction | [PRODUCT.md](PRODUCT.md) and [DESIGN.md](DESIGN.md) |
| Local setup and publishing | [README.md](README.md) and [docs/release.md](docs/release.md) |

## Data and build behavior

- Use `etl --zip <archive> --bess-only --db <path>` for the Atlas pipeline. Use a fresh database for each snapshot or when switching import schemas. The ETL resumes the same snapshot by skipping table and filename pairs stored in `_import_progress`.
- Preserve the public export contract. Use `--profile public` for `dist/data/` and `site/public/data/`. The default rounds valid coordinates to two decimal places and omits street addresses and postal codes. The Atlas CSV omits coordinates and escapes spreadsheet formulas. Keep exact-location exports private.
- Count registry units and preserve the distinction between all imported BESS units and the mappable public subset. Keep missing measurements unknown and sum available values in MW and MWh.
- Assemble `dist/` with `uv run --no-sync build-static-site`. It verifies the metadata and checksums of any public data, then stages Astro output before copying the shell. Use one export location per build. The frontend needs `data/bess.geojson` for a data-backed preview.
- Keep generated data, DuckDB files, private exports and build output out of commits. The live Pages deployment is owned by **Refresh Pages Data**. **Validate Pages Source** and **Smoke Test Pages Build** upload validation artifacts.

## Verification

Match CI with Node.js from `.nvmrc`, Python from `.python-version`, `npm ci`, and `uv sync --locked`.

- For frontend logic, run `npm test`. Run `npm run format:check` for changes to the site or JS tests.
- For Python data, export or build logic, run `uv run --no-sync python -m unittest discover -s tests -v`. With npm dependencies installed, the suite also exercises the Astro build.
- For browser behavior, build the shell and run `npm run test:browser`. The tests supply fixture data and cover desktop and mobile. See the [README](README.md#development-and-verification) for local Chromium setup.
- For release pipeline changes, use the fixture workflow described in the [release runbook](docs/release.md). Verify live deployment separately if it is part of the task.
