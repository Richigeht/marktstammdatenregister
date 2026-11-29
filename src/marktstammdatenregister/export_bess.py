#!/usr/bin/env python3
"""
Export BESS datasets from MaStR DuckDB.
"""

import argparse
import json
from datetime import datetime, timezone
from hashlib import file_digest
from pathlib import Path

import pandas as pd

from .data import (
    DEFAULT_DB,
    PUBLIC_COORDINATE_DECIMALS,
    load_bess_dataframe,
    open_db,
    round_coordinates,
    valid_coordinates,
)
from .paths import DIST_DATA_DIR, DIST_DIR, PRIVATE_EXPORT_DIR, SITE_DIR


FULL_EXPORT_COLUMNS = [
    "unit_id",
    "plant_name",
    "storage_id",
    "operator_id",
    "operator_name",
    "bundesland",
    "district",
    "municipality",
    "postal_code",
    "city",
    "address",
    "latitude",
    "longitude",
    "operating_status",
    "battery_technology",
    "technology",
    "energy_source",
    "commissioning_date",
    "registration_date",
    "net_power_mw",
    "gross_power_mw",
    "usable_capacity_mwh",
]

WEB_EXPORT_COLUMNS = [
    "unit_id",
    "plant_name",
    "operator_name",
    "bundesland",
    "district",
    "city",
    "latitude",
    "longitude",
    "operating_status",
    "battery_technology",
    "commissioning_date",
    "net_power_mw",
    "usable_capacity_mwh",
]


ARTIFACT_NAMES = {"bess.geojson", "bess.json", "bess.parquet"}


def artifact_digest(path: Path) -> str:
    with path.open("rb") as artifact:
        return file_digest(artifact, "sha256").hexdigest()


def verify_public_data(data_dir: Path) -> bool:
    """Check that a populated site data folder matches a public export."""
    if not data_dir.exists() or (data_dir.is_dir() and not any(data_dir.iterdir())):
        return False
    try:
        summary = json.loads((data_dir / "summary.json").read_text(encoding="utf-8"))
        artifacts = summary["artifacts"]
        decimals = summary["coordinate_precision_decimals"]
        files = {path.name for path in data_dir.iterdir()} - {"summary.json"}
        if (
            summary["export_profile"] == "public"
            and type(decimals) is int
            and 0 <= decimals <= PUBLIC_COORDINATE_DECIMALS
            and files
            and files <= ARTIFACT_NAMES
            and artifacts == {name: artifact_digest(data_dir / name) for name in files}
        ):
            return True
    except (OSError, ValueError, KeyError, TypeError):
        pass
    raise SystemExit(
        f"Unverified public data in {data_dir}. Move the existing data folder aside "
        "and regenerate it with export-bess --profile public before building the site."
    )


def normalize_records(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    trimmed = df[columns].copy()
    for column in ["commissioning_date", "registration_date"]:
        if column in trimmed.columns:
            trimmed[column] = trimmed[column].astype("string")
    return trimmed.sort_values(
        ["net_power_mw", "usable_capacity_mwh", "plant_name"],
        ascending=[False, False, True],
        na_position="last",
    )


def build_geojson(df: pd.DataFrame) -> dict:
    df = df.loc[valid_coordinates(df)].copy()
    features = []
    for record in json_records(df):
        lon = float(record.pop("longitude"))
        lat = float(record.pop("latitude"))
        features.append(
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [lon, lat]},
                "properties": record,
            }
        )
    return {"type": "FeatureCollection", "features": features}


def json_records(df: pd.DataFrame) -> list[dict]:
    """Convert pandas missing and non-finite values to JSON null at the boundary."""
    return json.loads(df.to_json(orient="records", force_ascii=False, date_format="iso"))


def write_summary(
    all_df: pd.DataFrame,
    mapped_df: pd.DataFrame,
    out_path: Path,
    coordinate_precision: int | None,
    profile: str,
    artifacts: dict[str, str],
    source_export_date: str | None,
    built_at_utc: str,
):
    summary = {
        "plants": int(len(all_df)),
        "mapped_plants": int(len(mapped_df)),
        "public_plants": int(len(mapped_df)),
        "total_net_power_mw": round(float(all_df["net_power_mw"].fillna(0).sum()), 3),
        "total_usable_capacity_mwh": round(float(all_df["usable_capacity_mwh"].fillna(0).sum()), 3),
        "public_net_power_mw": round(float(mapped_df["net_power_mw"].fillna(0).sum()), 3),
        "public_usable_capacity_mwh": round(float(mapped_df["usable_capacity_mwh"].fillna(0).sum()), 3),
        "coordinate_precision_decimals": coordinate_precision,
        "export_profile": profile,
        "artifacts": artifacts,
        "source_export_date": source_export_date,
        "built_at_utc": built_at_utc,
        "bundeslaender": sorted(value for value in all_df["bundesland"].dropna().unique() if value),
        "operating_statuses": sorted(
            value for value in all_df["operating_status"].dropna().unique() if value
        ),
    }
    out_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description="Export MaStR BESS artifacts")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB, help="DuckDB file path")
    parser.add_argument(
        "--out-dir", type=Path,
        help="Output directory (defaults to dist/data for public or private-exports/<profile>)",
    )
    parser.add_argument(
        "--profile",
        choices=["public", "internal", "full"],
        default="public",
        help="Export profile: public-safe web payload, internal exact payload, or full dataset export",
    )
    parser.add_argument(
        "--format",
        nargs="+",
        choices=["parquet", "geojson", "json"],
        default=None,
        help="Export one or more artifact formats",
    )
    parser.add_argument(
        "--coordinate-decimals",
        type=int,
        default=PUBLIC_COORDINATE_DECIMALS,
        help="Decimal places for public coordinates (0–2, default: 2)",
    )
    parser.add_argument(
        "--source-export-date",
        default=None,
        help="Optional source export date string to embed in summary metadata",
    )
    args = parser.parse_args()

    is_public = args.profile == "public"
    if is_public and not 0 <= args.coordinate_decimals <= PUBLIC_COORDINATE_DECIMALS:
        parser.error("--coordinate-decimals must be between 0 and 2 for the public profile")
    default_dir = DIST_DATA_DIR if is_public else PRIVATE_EXPORT_DIR / args.profile
    out_dir = (args.out_dir or default_dir).expanduser().resolve()
    if not is_public and any(
        out_dir.is_relative_to(path.resolve()) for path in (DIST_DIR, SITE_DIR / "public")
    ):
        parser.error("Exact exports require a directory outside dist/ and site/public/")

    conn = open_db(args.db, read_only=True)
    try:
        df = load_bess_dataframe(conn)
    finally:
        conn.close()

    if df.empty:
        raise SystemExit("No BESS records found in the database.")

    out_dir.mkdir(parents=True, exist_ok=True)
    built_at_utc = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    full_df = normalize_records(df, FULL_EXPORT_COLUMNS)
    mapped_exact_df = normalize_records(
        df.loc[valid_coordinates(df)],
        WEB_EXPORT_COLUMNS,
    )
    if is_public:
        export_df = round_coordinates(mapped_exact_df, args.coordinate_decimals)
        formats = args.format or ["geojson"]
    elif args.profile == "internal":
        export_df = mapped_exact_df
        formats = args.format or ["geojson", "json"]
    else:
        export_df = full_df
        formats = args.format or ["parquet", "json", "geojson"]

    if "parquet" in formats:
        parquet_path = out_dir / "bess.parquet"
        export_df.to_parquet(parquet_path, index=False)
        print(f"Wrote {parquet_path}")

    if "json" in formats:
        json_path = out_dir / "bess.json"
        json_path.write_text(json.dumps(json_records(export_df), ensure_ascii=False, allow_nan=False), encoding="utf-8")
        print(f"Wrote {json_path}")

    if "geojson" in formats:
        geojson_path = out_dir / "bess.geojson"
        geojson_path.write_text(json.dumps(build_geojson(export_df), ensure_ascii=False, allow_nan=False), encoding="utf-8")
        print(f"Wrote {geojson_path}")

    summary_path = out_dir / "summary.json"
    write_summary(
        full_df,
        mapped_exact_df,
        summary_path,
        args.coordinate_decimals if is_public else None,
        args.profile,
        {f"bess.{fmt}": artifact_digest(out_dir / f"bess.{fmt}") for fmt in formats},
        args.source_export_date,
        built_at_utc,
    )
    print(f"Wrote {summary_path}")
