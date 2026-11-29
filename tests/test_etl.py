import io
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch
from zipfile import ZIP_DEFLATED, ZipFile

import duckdb
import pandas as pd
from lxml import etree

from marktstammdatenregister.data import load_bess_dataframe
from marktstammdatenregister.etl import main


def run_etl(*args):
    with (
        patch.object(sys, "argv", ["etl", *map(str, args)]),
        redirect_stdout(io.StringIO()),
        redirect_stderr(io.StringIO()),
    ):
        main()


class ZipImportTests(unittest.TestCase):
    def test_bess_zip_matches_full_import_and_resumes(self):
        files = {
            "Katalogwerte.xml": (
                "<Katalogwerte><Katalogwert><Id>7</Id><Wert>Berlin</Wert>"
                "<KatalogKategorieId>1</KatalogKategorieId></Katalogwert></Katalogwerte>"
            ),
            "Marktakteure_1.xml": (
                "<Marktakteure><Marktakteur><MastrNummer>ABR1</MastrNummer>"
                "<Firmenname>Müller &amp; Söhne</Firmenname></Marktakteur></Marktakteure>"
            ),
            "Marktakteure_2.xml": (
                "<Marktakteure><Marktakteur><MastrNummer>ABR2</MastrNummer>"
                "</Marktakteur></Marktakteure>"
            ),
            "EinheitenStromSpeicher.xml": (
                "<EinheitenStromSpeicher><EinheitStromSpeicher>"
                "<EinheitMastrNummer>SEE1</EinheitMastrNummer><SpeMastrNummer>SPE1</SpeMastrNummer>"
                "<AnlagenbetreiberMastrNummer>ABR1</AnlagenbetreiberMastrNummer>"
                "<Bundesland>7</Bundesland><Breitengrad>52.523456</Breitengrad>"
                "<Laengengrad>13.406789</Laengengrad><Nettonennleistung>1250</Nettonennleistung>"
                "<Registrierungsdatum>2025-05-01</Registrierungsdatum>"
                "</EinheitStromSpeicher></EinheitenStromSpeicher>"
            ),
            "AnlagenStromSpeicher.xml": (
                "<AnlagenStromSpeicher><AnlageStromSpeicher><MaStRNummer>SPE1</MaStRNummer>"
                "<NutzbareSpeicherkapazitaet>2500</NutzbareSpeicherkapazitaet>"
                "</AnlageStromSpeicher></AnlagenStromSpeicher>"
            ),
            "Netze.xml": "<Netze><Netz/></Netze>",
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive_path = root / "export.zip"
            full_db = root / "full.duckdb"
            bess_db = root / "bess.duckdb"
            data_dir = root / "Gesamtdatenexport_20250502"
            data_dir.mkdir()
            with ZipFile(archive_path, "w", compression=ZIP_DEFLATED) as archive:
                archive.writestr("Gesamtdatenexport_20250501/Katalogwerte.xml", "not XML")
                for name, xml in files.items():
                    (data_dir / name).write_text(xml, encoding="utf-8")
                    archive.writestr(f"{data_dir.name}/{name}", xml)

            run_etl("--data-dir", data_dir, "--db", full_db)
            bess_args = ("--zip", archive_path, "--bess-only", "--db", bess_db)
            run_etl(*bess_args)
            run_etl(*bess_args)

            with duckdb.connect(str(full_db), read_only=True) as full:
                expected = load_bess_dataframe(full)
            with duckdb.connect(str(bess_db), read_only=True) as bess:
                pd.testing.assert_frame_equal(load_bess_dataframe(bess), expected)
                self.assertEqual(expected["operator_name"].tolist(), ["Müller & Söhne"])
                self.assertEqual(expected["usable_capacity_mwh"].tolist(), [2.5])
                self.assertEqual(bess.table("Marktakteure").columns, ["MastrNummer", "Firmenname"])
                self.assertNotIn(("Netze",), bess.execute("SHOW TABLES").fetchall())
                self.assertEqual(bess.execute("SELECT count(*) FROM _import_progress").fetchone(), (5,))

            with self.assertRaisesRegex(SystemExit, "columns differ from the requested schema"):
                run_etl("--zip", archive_path, "--tables", "Marktakteure", "--db", bess_db)

    def test_bad_zip_member_rolls_back_its_rows(self):
        valid = "<Marktakteure><Marktakteur><MastrNummer>ABR1</MastrNummer></Marktakteur></Marktakteure>"
        truncated = "<Marktakteure><Marktakteur><MastrNummer>ABR2</MastrNummer></Marktakteur>"
        with tempfile.TemporaryDirectory() as tmp:
            archive_path = Path(tmp) / "export.zip"
            db = Path(tmp) / "import.duckdb"
            with ZipFile(archive_path, "w", compression=ZIP_DEFLATED) as archive:
                archive.writestr("Marktakteure_1.xml", valid)
                archive.writestr("Marktakteure_2.xml", truncated)

            with self.assertRaises(etree.XMLSyntaxError):
                run_etl("--zip", archive_path, "--tables", "Marktakteure", "--batch-size", 1, "--db", db)

            with duckdb.connect(str(db), read_only=True) as conn:
                self.assertEqual(conn.execute("SELECT MastrNummer FROM Marktakteure").fetchall(), [("ABR1",)])
                self.assertEqual(
                    conn.execute("SELECT file_name FROM _import_progress").fetchall(),
                    [("Marktakteure_1.xml",)],
                )
