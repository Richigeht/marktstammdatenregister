# BESS Atlas and MaStR DuckDB tools

Explore German battery storage registrations on the [BESS Atlas](https://bess-atlas.yeah-cool.io), or import a Marktstammdatenregister (MaStR) snapshot into DuckDB for local analysis. The public Atlas uses Astro, ECharts, and Leaflet with Supercluster. Shared filters drive the map, charts, table, totals, and CSV download. Filter settings can be bookmarked, and state chart bars filter the explorer.

## Build and preview the Atlas

Use Node.js from [`.nvmrc`](.nvmrc), Python from [`.python-version`](.python-version), and [uv](https://docs.astral.sh/uv/). Download the **Gesamtdatenexport** ZIP from the [MaStR download page](https://www.marktstammdatenregister.de/MaStR/Datendownload). Run the following from the repository root. Replace the example ZIP path and dates with your snapshot's values.

```bash
npm ci
uv sync --locked
uv run --no-sync etl --zip /path/to/Gesamtdatenexport_YYYYMMDD_XX.X.zip --bess-only --db bess-YYYY-MM-DD.duckdb
uv run --no-sync export-bess --profile public --db bess-YYYY-MM-DD.duckdb --source-export-date YYYY-MM-DD
uv run --no-sync build-static-site
python3 -m http.server 8000 --bind 127.0.0.1 --directory dist
```

Open `http://localhost:8000`. The importer streams the four BESS source tables and only the columns used by the export. The staged build assembles `dist/` and keeps the verified public dataset in `dist/data/`. For hosting, scheduled refreshes, and releases, see the [release runbook](docs/release.md).

## Import for SQL analysis

Omit `--bess-only` to import the default tables with their full source columns. Use `--tables` to select a different set of tables. The ETL reads schemas from the bundled `xsd.zip` or an extracted `xsd/` directory. The default database is `mastr.duckdb` in the repository root.

```bash
uv sync --locked
uv run etl --zip /path/to/Gesamtdatenexport_YYYYMMDD_XX.X.zip
uv run etl --data-dir /path/to/extracted-xml --db selected.duckdb --tables EinheitenStromSpeicher AnlagenEegSpeicher
```

The first command imports the default tables. The second illustrates a separate import from an extracted directory. Supply either `--zip` or `--data-dir`. If you omit both, the ETL selects the newest `Gesamtdatenexport_*` directory by name under the repository root.

Rerun the same import to resume the same snapshot. The ETL commits each XML file with its progress record and rolls back a file if its import is interrupted. Use a new `--db` path for a new snapshot or to switch between reduced and full schemas. The progress table keys by table and filename, which MaStR can reuse across snapshots. For an intentional rebuild, `--drop` discards the selected tables and their recorded progress before importing.

| Default table | Content |
| --- | --- |
| `EinheitenStromSpeicher` | Storage units, including location, power, technology, and status |
| `AnlagenStromSpeicher` | Storage registrations with usable capacity |
| `AnlagenEegSpeicher` | EEG data for storage registrations |
| `EinheitenAenderungNetzbetreiberzuordnungen` | Changes to grid operator assignments |
| `Netzanschlusspunkte` | Grid connection points |
| `Netze` | Grid networks |
| `Marktakteure` | Market participants, including plant operators |
| `Katalogkategorien` | Catalog categories |
| `Katalogwerte` | Labels for catalog codes |

Check progress in either database:

```sql
SELECT table_name, COUNT(*) AS files, SUM(rows) AS total_rows
FROM _import_progress
GROUP BY table_name
ORDER BY table_name;
```

## Export profiles and location privacy

| Profile | Records and location fields | Default output |
| --- | --- | --- |
| `public` | Units with valid coordinates rounded to two decimals. Retains city, district, and federal state. Omits street addresses and postal codes. | `dist/data/` with GeoJSON and a summary |
| `internal` | Mapped units with source coordinates and the same fields as the public profile. | `private-exports/internal/` with GeoJSON, JSON, and a summary |
| `full` | All BESS units with source coordinates and address fields. GeoJSON includes only units with valid coordinates. | `private-exports/full/` with GeoJSON, JSON, Parquet, and a summary |

Use the `public` profile for static hosting. Run `uv run export-bess --help` for database, directory, and format options. Set `--coordinate-decimals 1` or `0` for coarser public locations. Keep the other profiles in private storage. The Atlas CSV omits all coordinates and escapes spreadsheet formulas. The public Atlas count describes mapped registry units, and the summary also records the total imported unit count. Multiple units can belong to one physical site. Missing power or capacity remains unknown.

### Browse a local database with Streamlit

```bash
uv run streamlit run src/marktstammdatenregister/streamlit_app.py
```

Choose a DuckDB file in the sidebar. Streamlit defaults to `mastr.duckdb` and supports the reduced BESS database too. Privacy mode uses rounded coordinates in the map, table, and CSV and removes address fields. To enable source coordinates and addresses for a private instance:

```bash
uv run streamlit run src/marktstammdatenregister/streamlit_app.py -- --exact-locations
```

## Query examples

Open a full-schema database with the optional [DuckDB CLI](https://duckdb.org/docs/installation):

```bash
duckdb mastr.duckdb
```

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

**Operating storage power by federal state:**

```sql
SELECT
    bl.Wert AS Bundesland,
    COUNT(*)                           AS Anlagen,
    ROUND(SUM(Nettonennleistung) / 1e6, 2) AS GW_Leistung
FROM EinheitenStromSpeicher e
LEFT JOIN Katalogwerte bl ON e.Bundesland = bl.Id
JOIN Katalogwerte bs ON e.EinheitBetriebsstatus = bs.Id
WHERE bs.Wert = 'In Betrieb'
GROUP BY bl.Wert
ORDER BY GW_Leistung DESC;
```

**Find a plant operator:**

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

## Development and verification

- `src/marktstammdatenregister/` contains the ETL, DuckDB query, export, build, and Streamlit app.
- `site/` contains the static Atlas. The map bundles a Natural Earth Germany boundary for use when OpenStreetMap tiles are unavailable.
- `tests/` contains Python, Node, and Playwright tests. [AGENTS.md](AGENTS.md) maps changes to the relevant checks.

Run the formatting and unit checks after installing dependencies:

```bash
npm run format:check
npm test
uv run --no-sync python -m unittest discover -s tests -v
```

For hot reload with data, export the public profile to `site/public/data/` with `--out-dir site/public/data`, then run `npm run dev`. Use one export location when building the site. `npm run build` writes Astro output to `.astro-build/`. Use `uv run --no-sync build-static-site` to assemble `dist/` for preview, tests, or release.

For the browser tests, build `dist/` first. Playwright supplies fixture data and runs at desktop and mobile sizes. The local config uses `/usr/bin/chromium` by default. To use Playwright's bundled Chromium instead:

```bash
uv run --no-sync build-static-site
npx playwright install chromium
CI=1 npm run test:browser
```

For another system Chromium path, set `PLAYWRIGHT_CHROMIUM_EXECUTABLE` to the executable when running `npm run test:browser`.

## Serve the release in a container

Build the public site first. Pass only the Dockerfile and assembled `dist/` to the Docker build context:

```bash
tar -cf - Dockerfile dist | docker build -t mastr-bess-static -
docker run --rm -p 127.0.0.1:8080:80 mastr-bess-static
```

Open `http://localhost:8080`. Nginx serves the prebuilt site and its public dataset.

## References

- [MaStR bulk export](https://www.marktstammdatenregister.de/MaStR/Datendownload) and [data definitions](https://www.marktstammdatenregister.de/MaStRHilfe/subpages/GrundlagenDatendefinition.html) from the Bundesnetzagentur
- [Product scope](PRODUCT.md) and [design reference](DESIGN.md)
- [Astro migration notes](docs/implementation-plan.md)
