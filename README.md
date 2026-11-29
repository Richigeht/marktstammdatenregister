# Marktstammdatenregister → DuckDB

Imports the German energy asset registry ([MaStR](https://www.marktstammdatenregister.de)) bulk export into a local [DuckDB](https://duckdb.org) database for fast SQL analysis.

## Repository layout

- `src/marktstammdatenregister/` — Python package for ETL, export, and app logic
- `site/` — source files for the static browser
- `dist/` — generated static site output for GitHub Pages and the container image
- `dist/data/` — exported static data artifacts consumed by the browser

## What's in the database

| Table                                        | Description                                                        |
| -------------------------------------------- | ------------------------------------------------------------------ |
| `EinheitenStromSpeicher`                     | Battery storage units (BESS) — location, power, technology, status |
| `AnlagenEegSpeicher`                         | EEG subsidy data for storage systems                               |
| `AnlagenStromSpeicher`                       | Storage system registrations (capacity, linked units)              |
| `EinheitenAenderungNetzbetreiberzuordnungen` | Changes to grid operator assignments                               |
| `Netzanschlusspunkte`                        | Grid connection points                                             |
| `Netze`                                      | Grid networks                                                      |
| `Marktakteure`                               | Market participants (operators, grid operators, etc.)              |
| `Katalogkategorien`                          | Lookup: enum category names                                        |
| `Katalogwerte`                               | Lookup: enum code → human-readable label                           |
| `_import_progress`                           | Internal: tracks which files have been imported                    |

Enum fields (e.g. `Bundesland`, `Batterietechnologie`) are stored as integer codes.
Join to `Katalogwerte` to resolve them to text — see [Resolving enum codes](#resolving-enum-codes) below.

## Requirements

- Node.js 26 LTS and npm (Astro frontend builds)
- Python as pinned in [`.python-version`](.python-version)
- [uv](https://docs.astral.sh/uv/) — `brew install uv`
- [DuckDB CLI](https://duckdb.org/docs/installation) — `brew install duckdb`

## Setup

```bash
git clone <this-repo>
cd marktstammdatenregister

# Download the bulk export from:
# https://www.marktstammdatenregister.de/MaStR/Datendownload
# Unzip into the project directory — folder name: Gesamtdatenexport_YYYYMMDD_XX.X/

uv sync
npm ci
```

## Import data

```bash
uv run etl
```

This reads all XSD schemas, creates the DuckDB tables, and streams the XML files into `mastr.duckdb`.
Large tables (e.g. `EinheitenStromSpeicher`) take a few minutes.
The importer reads schemas from either the extracted `xsd/` folder or the bundled `xsd.zip`.

**Resume after interruption** — already-completed files are tracked in `_import_progress` and skipped automatically:

```bash
uv run etl   # safe to re-run
```

**Import specific tables only:**

```bash
uv run etl --tables EinheitenStromSpeicher AnlagenEegSpeicher
```

For a BESS export, stream the required tables and columns directly from the ZIP into a separate database.

```bash
uv run etl --zip Gesamtdatenexport_YYYYMMDD_XX.X.zip --bess-only --db bess.duckdb
uv run export-bess --db bess.duckdb
```

**Re-import from scratch (drop + recreate):**

```bash
uv run etl --drop
```

**Check import progress:**

```sql
SELECT table_name, COUNT(*) AS files, SUM(rows) AS total_rows
FROM _import_progress
GROUP BY table_name
ORDER BY table_name;
```

## Querying the database

### Browse BESS plants in Streamlit

```bash
uv run streamlit run src/marktstammdatenregister/streamlit_app.py
```

The app opens the generated `mastr.duckdb` and lets you filter storage plants by state, status, battery technology, power, and capacity. Privacy mode starts enabled. The map, table, and CSV use coordinates rounded to two decimal places, and the details and CSV omit street addresses and postal codes.

Features:

- map view of BESS plants with size-scaled markers
- browsable table with export to CSV
- detail view for a selected plant with operator, status, power, capacity, city, and federal state
- works against any MaStR DuckDB path you provide in the sidebar

If your DuckDB is stored elsewhere, change the path in the sidebar after the app starts.

To show the source coordinates and addresses in an internal Streamlit instance, start it with:

```bash
uv run streamlit run src/marktstammdatenregister/streamlit_app.py -- --exact-locations
```

### Export compact static data

```bash
uv run export-bess
```

The default `public` profile writes the privacy-mode dataset to `dist/data/`.

- `dist/data/bess.geojson` contains units with valid coordinates, rounded to two decimal places. City and district are included. Street addresses and postal codes are omitted.
- `dist/data/summary.json` records the rounding precision, source date, and counts for the registry and public dataset.

Use the public profile for GitHub Pages, static hosting, and the container. Use `--coordinate-decimals 1` or `0` for coarser locations.

You can override input and output paths:

```bash
uv run export-bess --profile public --db /path/to/mastr.duckdb --out-dir dist/data
```

For internal analysis with source coordinates, use the `internal` profile.

```bash
uv run export-bess --profile internal
```

This writes `bess.geojson`, `bess.json`, and `summary.json` under `private-exports/internal/`.

For the full dataset, including address fields, use the `full` profile. Its default output is `private-exports/full/`.

```bash
uv run export-bess --profile full --format parquet json geojson
```

Keep exact exports in a private directory. The exporter reserves `dist/` and `site/public/` for public data.

### Static site for GitHub Pages

The public frontend is built with **Astro**, **Apache ECharts**, and **Leaflet** with Supercluster. Its route lives in [site/src/pages/index.astro](site/src/pages/index.astro). Dependencies and fonts are bundled locally; OpenStreetMap serves map tiles. A bundled public-domain [Natural Earth](https://www.naturalearthdata.com/about/terms-of-use/) Germany boundary provides geographic context if external tiles fail. The Python ETL and optional Streamlit app remain available.

The dashboard shares search, federal state, status, technology, minimum power and capacity filters across the map, charts, paginated/sortable table, totals and CSV download. State bars filter the explorer. Filter URLs can be bookmarked. Unknown measurements remain unknown and are excluded from totals. CSV export neutralizes spreadsheet formulas and omits coordinates.

Generated output lives in `dist/` and reads exported data from `dist/data/`. `uv run build-static-site` stages an Astro production build, verifies the public export, and preserves the verified data in `dist/`. Astro clears its own output directory, so use the staged build command.

Build the static payload like this:

```bash
npm ci
uv run etl
uv run export-bess --profile public --out-dir dist/data
uv run build-static-site
```

Then preview locally:

```bash
python3 -m http.server 8000 -d dist
```

Open `http://localhost:8000`.

To host on GitHub Pages:

- commit `site/` and the workflow files
- enable GitHub Pages in repo settings
- [pages.yml](.github/workflows/pages.yml) rebuilds the static shell from `site/` on pull requests and pushes to `main` and uploads it as a validation artifact
- [refresh-pages-data.yml](.github/workflows/refresh-pages-data.yml) downloads the latest MaStR ZIP, streams the four BESS source tables into DuckDB with `etl --zip ... --bess-only`, and deploys the generated site and data to Pages
- [smoke-test-pages.yml](.github/workflows/smoke-test-pages.yml) is a fast manual smoke test that skips the large download, generates a tiny fixture dataset, runs the ETL/export/site build, and uploads a build artifact without deploying Pages

This route does not need Streamlit, DuckDB, or Python on the host. The data is precomputed during export, and the browser filters the GeoJSON client-side.
The public map uses approximate locations. Release and upgrade steps are documented in [docs/release.md](docs/release.md).
The generated `summary.json` also carries metadata for the source export date and the UTC build timestamp so the site can show when the underlying MaStR dump was published and when the static site was rebuilt.

Notes:

- GitHub Actions artifacts are separate from git history; they are not stored "inside" the repository tree.
- `dist/` is generated output and should not be committed.

### Run the static browser in a container

Once `dist/` and `dist/data/` are populated, build and run the container:

```bash
docker build -t mastr-bess-static .
docker run --rm -p 8080:80 mastr-bess-static
```

Then open `http://localhost:8080`.

The container serves the static `dist/` output with Nginx. It does not run ETL or DuckDB inside the container. The intended flow is:

1. run `uv run etl`
2. run `uv run export-bess --profile public --out-dir dist/data`
3. run `uv run build-static-site`
4. build the container or deploy `dist/` to GitHub Pages

### Open the UI

```bash
duckdb -ui mastr.duckdb      # browser-based UI (recommended)
duckdb mastr.duckdb          # CLI
```

Or use the **SQLTools + DuckDB** VS Code extension to query from the editor.

### Resolving enum codes

Many fields store integer codes. Resolve them like this:

```sql
SELECT kw.Id, kw.Wert
FROM Katalogwerte kw
JOIN Katalogkategorien kk ON kw.KatalogKategorieId = kk.Id
WHERE kk.Name = 'Batterietechnologie';
```

Use in a query:

```sql
SELECT
    e.EinheitMastrNummer,
    e.NameStromerzeugungseinheit,
    e.Nettonennleistung,
    bt.Wert AS Batterietechnologie,
    bl.Wert AS Bundesland
FROM EinheitenStromSpeicher e
LEFT JOIN Katalogwerte bt ON e.Batterietechnologie = bt.Id
LEFT JOIN Katalogwerte bl ON e.Bundesland          = bl.Id
LIMIT 20;
```

### Example queries

**Find a plant by name:**

```sql
SELECT EinheitMastrNummer, NameStromerzeugungseinheit, Ort, Nettonennleistung
FROM EinheitenStromSpeicher
WHERE NameStromerzeugungseinheit ILIKE '%smareg4%';
```

**Large commercial BESS (> 1 MW):**

```sql
SELECT
    e.EinheitMastrNummer,
    e.NameStromerzeugungseinheit,
    e.Ort,
    e.Nettonennleistung / 1000.0 AS MW,
    bt.Wert AS Batterietechnologie
FROM EinheitenStromSpeicher e
LEFT JOIN Katalogwerte bt ON e.Batterietechnologie = bt.Id
WHERE e.Nettonennleistung > 1000
ORDER BY e.Nettonennleistung DESC;
```

**Storage capacity by federal state:**

```sql
SELECT
    bl.Wert AS Bundesland,
    COUNT(*)                           AS Anlagen,
    ROUND(SUM(Nettonennleistung) / 1e6, 2) AS GW_Leistung
FROM EinheitenStromSpeicher e
LEFT JOIN Katalogwerte bl ON e.Bundesland = bl.Id
WHERE e.EinheitBetriebsstatus = 35   -- in Betrieb
GROUP BY bl.Wert
ORDER BY GW_Leistung DESC;
```

**Find who operates a plant (Netzbetreiber):**

```sql
SELECT
    e.EinheitMastrNummer,
    e.NameStromerzeugungseinheit,
    m.Firmenname AS Betreiber
FROM EinheitenStromSpeicher e
LEFT JOIN Marktakteure m ON e.AnlagenbetreiberMastrNummer = m.MastrNummer
WHERE e.NameStromerzeugungseinheit ILIKE '%smareg4%';
```

**Grid connection point for a unit:**

```sql
SELECT
    e.EinheitMastrNummer,
    e.NameStromerzeugungseinheit,
    n.NetzanschlusspunktBezeichnung,
    n.Spannungsebene,
    n.MaximaleEinspeiseleistung
FROM EinheitenStromSpeicher e
LEFT JOIN Lokationen l   ON e.LokationMaStRNummer = l.LokationMaStRNummer   -- if Lokationen imported
LEFT JOIN Netzanschlusspunkte n ON n.LokationMaStRNummer = e.LokationMaStRNummer
WHERE e.NameStromerzeugungseinheit ILIKE '%smareg4%';
```

**EEG subsidy data for a storage unit:**

```sql
SELECT
    e.EinheitMastrNummer,
    e.NameStromerzeugungseinheit,
    eeg.EegMaStRNummer,
    eeg.EegInbetriebnahmedatum,
    eeg.AusschreibungZuschlag,
    stor.NutzbareSpeicherkapazitaet
FROM EinheitenStromSpeicher e
LEFT JOIN AnlagenEegSpeicher  eeg  ON e.EegMaStRNummer  = eeg.EegMaStRNummer
LEFT JOIN AnlagenStromSpeicher stor ON e.SpeMastrNummer  = stor.MaStRNummer
WHERE e.NameStromerzeugungseinheit ILIKE '%smareg4%';
```

## Frontend development and verification

```bash
npm ci
# Build a publishable shell without deleting dist/data
uv run build-static-site
python3 -m http.server 8000 -d dist

# Pure data behavior + Python export/build tests
npm test
uv run python -m unittest discover -s tests -v

# Chromium browser interactions at desktop and mobile sizes
npx playwright install chromium
PLAYWRIGHT_CHROMIUM_EXECUTABLE=/path/to/chromium npm run test:browser
```

For hot reload, put the exported data in `site/public/data/` (ignored by git), then run `npm run dev`. Never commit public or internal exports as source code. `npm run build` alone writes the shell to `.astro-build/`; use the Python build command for a complete publish directory with existing data.

CI uses the Node.js 26 version specified in `.nvmrc`, installs with `npm ci`, and validates the frontend on pull requests. Refresh Pages Data still owns live deployment, rebuilding the real source export before publishing. The manual smoke workflow uses a tiny XML fixture and does not deploy. Publishing the shell alone does not refresh data.

Current dependency research and migration decisions are in [docs/implementation-plan.md](docs/implementation-plan.md). Source documentation: [Astro GitHub Pages deployment](https://docs.astro.build/en/guides/deploy/github/) and [ECharts imports](https://echarts.apache.org/handbook/en/basics/import/).

## Data source

- **Marktstammdatenregister (MaStR)** — Bundesnetzagentur
- Bulk export: https://www.marktstammdatenregister.de/MaStR/Datendownload
- Data definitions: https://www.marktstammdatenregister.de/MaStRHilfe/subpages/GrundlagenDatendefinition.html
- Export format version: 25.2
