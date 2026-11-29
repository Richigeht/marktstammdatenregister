# BESS Atlas release documentation

## Upcoming release

- The public Atlas uses privacy mode for every map point. The public export rounds coordinates to two decimal places by default, roughly a kilometre of grid spacing in latitude. City, district, and federal state remain available. Street addresses and postal codes are omitted from the public dataset, and the Atlas CSV omits coordinates.
- Streamlit starts in privacy mode too. Its map, table, and CSV use rounded coordinates. Use the server-side `--exact-locations` option for a private instance.
- The `internal` and `full` export profiles default to `private-exports/internal/` and `private-exports/full/`. Keep those outputs out of public hosting and container builds.

## Build a release

Use Node.js 26 and the Python version in [`.python-version`](../.python-version). Start with a fresh `dist/data/` directory. For an upgrade from an older build, move the previous data directory out of the publish tree before regenerating it. Release builds verify the profile and file checksums in the new export's `summary.json`.

```bash
npm ci
uv sync --locked
uv run etl
uv run export-bess --profile public --out-dir dist/data
uv run build-static-site
```

The public data in `dist/data/` consists of `bess.geojson` and `summary.json` for this command. The summary reports `export_profile: public` and `coordinate_precision_decimals: 2`. The complete static release is `dist/`.

The [Refresh Pages Data workflow](../.github/workflows/refresh-pages-data.yml) rebuilds the site and public dataset from a fresh MaStR download and deploys them to GitHub Pages. Use **Run workflow** for a manual release from the default branch. The [Smoke Test Pages Build workflow](../.github/workflows/smoke-test-pages.yml) runs the same export and build steps with a small fixture and checks the published coordinates and location fields.
