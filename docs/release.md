# BESS Atlas release runbook

The public site runs on GitHub Pages with the custom domain [bess-atlas.yeah-cool.io](https://bess-atlas.yeah-cool.io). The Nginx container serves the same static output.

## Build from a MaStR snapshot

Use the Node.js and Python versions in [`.nvmrc`](../.nvmrc) and [`.python-version`](../.python-version) to match CI. Substitute the MaStR ZIP path and publication date below. Use a new DuckDB path for each snapshot. The importer records completed XML filenames, which MaStR can reuse between snapshots.

For a clean release, move any previous `dist/` aside before rebuilding. Keep `site/public/data/` empty for this workflow so the release uses only the newly generated data.

```bash
npm ci
uv sync --locked
uv run --no-sync etl --zip /path/to/Gesamtdatenexport_YYYYMMDD_XX.X.zip --bess-only --db bess-YYYY-MM-DD.duckdb
uv run --no-sync export-bess --profile public --db bess-YYYY-MM-DD.duckdb --out-dir dist/data --source-export-date YYYY-MM-DD
uv run --no-sync build-static-site
python3 -m http.server 8000 --bind 127.0.0.1 --directory dist
```

Open `http://localhost:8000` and confirm the dataset loads and the source date matches the download. The default release data consists of `bess.geojson` and `summary.json`. The summary records the source export date, UTC export generation time, registry and public counts, and SHA-256 checksums. The build validates the profile, coordinate precision metadata and checksums. The fixture workflow also checks the contents for rounded coordinates and omitted address fields.

For the public release, keep the default coordinate precision of two decimal places. The export includes city, district and federal state and omits street addresses and postal codes. The Atlas CSV omits coordinates. Store the `internal` and `full` profiles in private locations.

## GitHub Pages workflows

Set **Settings → Pages → Build and deployment → Source** to **GitHub Actions**.

| Workflow | Trigger | Output |
| --- | --- | --- |
| [Validate Pages Source](../.github/workflows/pages.yml) | Relevant source changes on pull requests and pushes to `main`, or manual dispatch | Formatting, unit and browser checks, plus a shell preview artifact |
| [Smoke Test Pages Build](../.github/workflows/smoke-test-pages.yml) | Manual dispatch | Fixture ZIP import, public export, privacy checks, and a complete preview artifact |
| [Refresh Pages Data](../.github/workflows/refresh-pages-data.yml) | Daily at 04:20 UTC, or manual dispatch | Fresh MaStR ZIP download, streamed BESS import, public export, complete `dist/` artifact, and live deployment |

For an on-demand release, select **Actions → Refresh Pages Data → Run workflow** and choose the default branch. Check that the **Deploy to GitHub Pages** step succeeded, then open the Atlas and confirm it loads and shows the source date from the run. If the run fails, use its logs to identify whether the download, import, export, build, or deployment failed. For a build error about unverified data, move the existing data directory aside and regenerate it with the public profile before retrying.

## Container hosting

After the build, follow the [README container commands](../README.md#serve-the-release-in-a-container). The image copies the assembled `dist/` tree into Nginx.
