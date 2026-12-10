from datetime import date, datetime
import unittest

import pandas as pd

from app import (
    IMAGEN_SHIFT_REQUIRED_COLUMNS,
    format_imagen_shift_dates,
    prepare_imagen_shift_file_data,
    reorder_imagen_shift_columns,
    validate_imagen_shift_headers,
)


def _valid_df(extra_columns=None):
    row = {col: "x" for col in IMAGEN_SHIFT_REQUIRED_COLUMNS}
    if extra_columns:
        row.update(extra_columns)
    return pd.DataFrame([row])


class TestImagenShiftHeaders(unittest.TestCase):
    def test_accepts_all_required_headers(self):
        is_valid, error_msg = validate_imagen_shift_headers({"Sheet1": _valid_df()})
        self.assertTrue(is_valid)
        self.assertEqual("", error_msg)

    def test_accepts_case_and_spacing_differences(self):
        df = _valid_df()
        df = df.rename(
            columns={
                "Received Date": "  RECEIVED DATE  ",
                "(PMS) Patient ID": "(pms) patient id",
                "OON 20%": "oon 20%",
            }
        )
        is_valid, error_msg = validate_imagen_shift_headers({"Work": df})
        self.assertTrue(is_valid, error_msg)

    def test_allows_extra_columns(self):
        is_valid, error_msg = validate_imagen_shift_headers(
            {"Sheet1": _valid_df({"Notes": "ok"})}
        )
        self.assertTrue(is_valid, error_msg)

    def test_rejects_missing_required_header(self):
        df = _valid_df()
        df = df.drop(columns=["Carrier Phone", "Remark 1"])
        is_valid, error_msg = validate_imagen_shift_headers({"Sheet1": df})
        self.assertFalse(is_valid)
        self.assertIn("Carrier Phone", error_msg)
        self.assertIn("Remark 1", error_msg)

    def test_accepts_when_one_sheet_has_all_headers(self):
        incomplete = pd.DataFrame([{"Location": "A", "Patient Name": "B"}])
        is_valid, error_msg = validate_imagen_shift_headers(
            {"Summary": incomplete, "Cover": incomplete, "Data": _valid_df()}
        )
        self.assertTrue(is_valid, error_msg)

    def test_rejects_empty_workbook(self):
        is_valid, error_msg = validate_imagen_shift_headers({})
        self.assertFalse(is_valid)
        self.assertEqual("No data found in file", error_msg)


class TestImagenShiftDateFormatting(unittest.TestCase):
    def test_formats_common_date_values_to_mmddyyyy(self):
        excel_serial = (date(2026, 10, 12) - date(1899, 12, 30)).days
        df = pd.DataFrame(
            [
                {
                    "Allocation Date": "2026-10-11",
                    "Appointment Date": datetime(2026, 10, 12, 15, 30),
                    "Received date": "2026-10-12",
                    "Work Date": excel_serial,
                    "QC Date": datetime(2026, 10, 13),
                    "Patient Name": "Ada",
                }
            ]
        )
        formatted = format_imagen_shift_dates({"Sheet1": df})["Sheet1"]
        self.assertEqual("10/11/2026", formatted.loc[0, "Allocation Date"])
        self.assertEqual("10/12/2026", formatted.loc[0, "Appointment Date"])
        self.assertEqual("10/12/2026", formatted.loc[0, "Received date"])
        self.assertEqual("10/12/2026", formatted.loc[0, "Work Date"])
        self.assertEqual(datetime(2026, 10, 13), formatted.loc[0, "QC Date"])

    def test_keeps_mmddyyyy_and_unparseable_values(self):
        df = pd.DataFrame(
            [
                {
                    "Appointment Date": "10/12/2026",
                    "Received date": "not a date",
                    "Work Date": "",
                }
            ]
        )
        formatted = format_imagen_shift_dates({"Sheet1": df})["Sheet1"]
        self.assertEqual("10/12/2026", formatted.loc[0, "Appointment Date"])
        self.assertEqual("not a date", formatted.loc[0, "Received date"])
        self.assertEqual("", formatted.loc[0, "Work Date"])

    def test_matches_date_headers_case_insensitively(self):
        df = pd.DataFrame(
            [{"  WORK DATE  ": "2026-01-05", "Appointment Date": "1/5/2026"}]
        )
        formatted = format_imagen_shift_dates({"Data": df})["Data"]
        self.assertEqual("01/05/2026", formatted.loc[0, "  WORK DATE  "])
        self.assertEqual("01/05/2026", formatted.loc[0, "Appointment Date"])


class TestImagenShiftColumnOrder(unittest.TestCase):
    def test_reorders_required_columns_and_keeps_extras_last(self):
        reversed_cols = list(reversed(IMAGEN_SHIFT_REQUIRED_COLUMNS)) + ["Extra Notes"]
        df = pd.DataFrame([{col: idx for idx, col in enumerate(reversed_cols)}])
        ordered = reorder_imagen_shift_columns(df)
        self.assertEqual(
            IMAGEN_SHIFT_REQUIRED_COLUMNS + ["Extra Notes"], list(ordered.columns)
        )

    def test_renames_headers_to_canonical_names(self):
        df = pd.DataFrame(
            [
                {
                    "agent name": "Ada",
                    "APPOINTMENT DATE": "2026-10-12",
                    "Extra": 1,
                }
            ]
        )
        ordered = reorder_imagen_shift_columns(df)
        self.assertEqual(
            ["Appointment Date", "Agent Name", "Extra"], list(ordered.columns)
        )

    def test_prepare_formats_dates_and_reorders(self):
        df = _valid_df()
        df = df[
            ["Remark 1", "Work Date", "Patient Name", "Appointment Date"]
            + [c for c in df.columns if c not in {"Remark 1", "Work Date", "Patient Name", "Appointment Date"}]
        ]
        df.loc[0, "Appointment Date"] = datetime(2026, 10, 12)
        df.loc[0, "Work Date"] = "2026-10-13"
        prepared = prepare_imagen_shift_file_data({"Sheet1": df})["Sheet1"]
        self.assertEqual(IMAGEN_SHIFT_REQUIRED_COLUMNS, list(prepared.columns))
        self.assertEqual("10/12/2026", prepared.loc[0, "Appointment Date"])
        self.assertEqual("10/13/2026", prepared.loc[0, "Work Date"])
