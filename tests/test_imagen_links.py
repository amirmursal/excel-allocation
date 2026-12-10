import os
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd
from openpyxl import load_workbook

from app import (
    add_imagen_link_column,
    imagen_link_base_url,
    imagen_link_enabled_for_channel,
    maybe_add_imagen_link_column,
)
import app as app_module


def _row():
    return pd.DataFrame(
        [
            {
                "Patient Name": "Jane Doe",
                "Patient DOB": "01/15/2010",
                "Subscriber Name": "John Doe",
                "Subscriber DOB": "03/02/1980",
                "(PMS) Subscriber ID": 12345.0,
                "(PMS) Payer": "Aetna",
                "Appointment Date": "10/06/2026",
                "Provider Name": "Dr. Smith",
                "Location": "Main Office",
                "(PMS) Patient ID": 67890.0,
                "Agent Name": "Ada",
            }
        ]
    )


class TestImagenLinks(unittest.TestCase):
    def test_base_url_defaults_to_localhost(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("COMPARISON_TOOL_BASE_URL", None)
            self.assertEqual("http://localhost:5002/", imagen_link_base_url())

    def test_base_url_uses_env(self):
        with patch.dict(os.environ, {"COMPARISON_TOOL_BASE_URL": "https://compare.example/"}):
            self.assertEqual("https://compare.example/", imagen_link_base_url())

    def test_builds_short_query_params(self):
        df = add_imagen_link_column(_row())
        self.assertEqual(list(df.columns)[-1], "Link")
        url = df.iloc[0]["Link"]
        self.assertTrue(url.startswith("http://localhost:5002/?"))
        self.assertIn("patient_name=Jane+Doe", url)
        self.assertIn("patient_dob=01%2F15%2F2010", url)
        self.assertIn("subscriber_name=John+Doe", url)
        self.assertIn("subscriber_dob=03%2F02%2F1980", url)
        self.assertIn("pms_subscriber_id=12345", url)
        self.assertIn("pms_payer=Aetna", url)
        self.assertIn("appointment_date=10%2F06%2F2026", url)
        self.assertIn("provider_name=Dr.+Smith", url)
        self.assertIn("location=Main+Office", url)
        self.assertNotIn("Patient Name", url)
        self.assertNotIn("(PMS)", url)
        self.assertNotIn("Appointment Date", url)
        self.assertNotIn("Provider Name", url)

    def test_skips_blank_values(self):
        df = pd.DataFrame(
            [{"Patient Name": "Jane Doe", "Subscriber Name": "", "(PMS) Payer": None}]
        )
        url = add_imagen_link_column(df).iloc[0]["Link"]
        self.assertIn("patient_name=Jane+Doe", url)
        self.assertNotIn("subscriber_name=", url)
        self.assertNotIn("pms_payer=", url)
        self.assertNotIn("appointment_date=", url)
        self.assertNotIn("provider_name=", url)
        self.assertNotIn("location=", url)

    def test_formats_appointment_date_from_datetime(self):
        from datetime import datetime

        df = pd.DataFrame(
            [{"Appointment Date": datetime(2026, 10, 6, 15, 30), "Location": "East"}]
        )
        url = add_imagen_link_column(df).iloc[0]["Link"]
        self.assertIn("appointment_date=10%2F06%2F2026", url)
        self.assertIn("location=East", url)

    def test_link_only_for_imagen_channels(self):
        self.assertTrue(imagen_link_enabled_for_channel(None))
        self.assertTrue(imagen_link_enabled_for_channel("imagen_day_shift"))
        self.assertTrue(imagen_link_enabled_for_channel("imagen_night_shift"))
        self.assertTrue(imagen_link_enabled_for_channel("imagen_ntbp"))
        self.assertTrue(imagen_link_enabled_for_channel("imagen_daily_consolidate"))
        self.assertFalse(imagen_link_enabled_for_channel("ev"))
        self.assertFalse(imagen_link_enabled_for_channel("nh"))
        self.assertFalse(imagen_link_enabled_for_channel("dental_bv"))
        self.assertFalse(imagen_link_enabled_for_channel("general"))

    def test_non_imagen_output_does_not_get_link(self):
        df = _row()
        out = maybe_add_imagen_link_column(df, "ev")
        self.assertNotIn("Link", list(out.columns))
        imagen = maybe_add_imagen_link_column(df, "imagen_day_shift")
        self.assertEqual(list(imagen.columns)[-1], "Link")

    def test_non_imagen_output_strips_existing_link(self):
        df = _row()
        df["Link"] = "http://localhost:5002/?patient_name=Jane"
        out = maybe_add_imagen_link_column(df, "nh")
        self.assertNotIn("Link", list(out.columns))

    def test_leaves_df_alone_without_source_columns(self):
        df = pd.DataFrame([{"Agent Name": "Ada"}])
        out = add_imagen_link_column(df)
        self.assertNotIn("Link", list(out.columns))

    def test_xlsx_link_is_hyperlink(self):
        dest = tempfile.NamedTemporaryFile(suffix=".xlsx", delete=False)
        dest.close()
        try:
            app_module._build_and_save_imagen_xlsx(
                {"Sheet1": _row()}, None, dest.name
            )
            exported = pd.read_excel(dest.name, dtype=str)
            self.assertEqual("Allocation Date", list(exported.columns)[0])
            self.assertEqual("Link", list(exported.columns)[-1])
            wb = load_workbook(dest.name)
            ws = wb.active
            link_col = None
            for idx, cell in enumerate(ws[1], start=1):
                if str(cell.value).strip().lower() == "link":
                    link_col = idx
                    break
            self.assertIsNotNone(link_col)
            cell = ws.cell(row=2, column=link_col)
            self.assertTrue(str(cell.value).startswith("http://localhost:5002/"))
            self.assertIsNotNone(cell.hyperlink)
            self.assertIn("patient_name=", cell.hyperlink.target)
            wb.close()
        finally:
            os.remove(dest.name)


if __name__ == "__main__":
    unittest.main()
