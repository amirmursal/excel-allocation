import os
import tempfile
import unittest

import pandas as pd
from openpyxl import Workbook

from app import (
    _compute_ar_ticker_counts,
    _is_ar_ticker_header_row,
    _normalize_ar_ticker_dataframe,
    _normalize_ar_ticker_workbook_with_styles,
)


def _write_xlsx(rows, sheet_name="Sheet1"):
    wb = Workbook()
    ws = wb.active
    ws.title = sheet_name
    for row in rows:
        ws.append(row)
    handle, path = tempfile.mkstemp(suffix=".xlsx")
    os.close(handle)
    wb.save(path)
    return path


class TestArTickerNormalization(unittest.TestCase):
    def test_header_match_ignores_spaces_and_newlines(self):
        self.assertTrue(
            _is_ar_ticker_header_row(["Claim", "OC\nStatus", "Priority  Work"])
        )
        self.assertTrue(_is_ar_ticker_header_row(["Name", "OC Status", "OSI Priority"]))
        self.assertFalse(_is_ar_ticker_header_row(["Claim", "Status", "Priority 1"]))

    def test_headers_in_first_row_are_not_skipped(self):
        raw = pd.DataFrame(
            [
                ["Claim", "OC Status", "Priority Work"],
                ["A1", "Done", "Priority 1"],
                ["A2", "", "Priority 2"],
            ]
        )
        normalized = _normalize_ar_ticker_dataframe(raw)
        self.assertEqual(2, len(normalized))
        counts = _compute_ar_ticker_counts(normalized)
        self.assertEqual(1, counts["Priority 1"]["Beginning"])
        self.assertEqual(1, counts["Priority 1"]["Completed"])
        self.assertEqual(1, counts["Priority 2"]["Pending"])

    def test_title_rows_then_header_still_work(self):
        raw = pd.DataFrame(
            [
                ["Andrea AR Board", None, None],
                [None, None, None],
                ["Claim", "OC Status", "Priority Work"],
                ["A1", "Done/Done", "Priority 1"],
            ]
        )
        normalized = _normalize_ar_ticker_dataframe(raw)
        self.assertEqual(1, len(normalized))
        counts = _compute_ar_ticker_counts(normalized)
        self.assertEqual(1, counts["Priority 1"]["Completed"])

    def test_workbook_finds_header_on_second_sheet(self):
        wb = Workbook()
        wb.active.title = "Cover"
        wb.active.append(["Cover page"])
        ws = wb.create_sheet("AR Data")
        ws.append(["Claim", "OC_Status", "Priority_Work"])
        ws.append(["A1", "Done", "Priority 1"])
        handle, path = tempfile.mkstemp(suffix=".xlsx")
        os.close(handle)
        wb.save(path)
        try:
            normalized, _, _, _ = _normalize_ar_ticker_workbook_with_styles(path)
            self.assertEqual(1, len(normalized))
            counts = _compute_ar_ticker_counts(normalized)
            self.assertEqual(1, counts["Priority 1"]["Beginning"])
        finally:
            os.remove(path)

    def test_osi_priority_numbers_map_to_priority_work(self):
        raw = pd.DataFrame(
            [
                ["Claim", "OC Status", "OSI Priority"],
                ["A1", "Done", 1],
                ["A2", "", 2],
                ["A3", "", 3],
                ["A4", "", 111],
            ]
        )
        normalized = _normalize_ar_ticker_dataframe(raw)
        self.assertEqual(4, len(normalized))
        counts = _compute_ar_ticker_counts(normalized)
        self.assertEqual(1, counts["Priority 1"]["Beginning"])
        self.assertEqual(1, counts["Priority 1"]["Completed"])
        self.assertEqual(1, counts["Priority 2"]["Pending"])
        self.assertEqual(1, counts["Priority 3"]["Pending"])

    def test_old_skip_two_rows_behavior_no_longer_drops_top_header(self):
        path = _write_xlsx(
            [
                ["Claim", "OC Status", "Priority Work"],
                ["A1", "", "Priority 3"],
            ]
        )
        try:
            normalized, _, _, _ = _normalize_ar_ticker_workbook_with_styles(path)
            self.assertFalse(normalized.empty)
        finally:
            os.remove(path)
