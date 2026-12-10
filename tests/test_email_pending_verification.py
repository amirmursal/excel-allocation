import unittest
from datetime import date

import pandas as pd

from email_pending_verification import (
    _extract_alerts_report_rows,
    _extract_patient_entered_from_words,
    _find_patient_entered_columns,
    _find_patient_entered_header,
    _pick_patient_and_date,
    collect_all_patient_rows,
    extract_doctor_name_from_filename,
    extract_printed_on_date,
    extract_printed_on_from_words,
    filter_previous_date_rows,
    attach_agent_emails,
    classify_pending_excel_label,
    load_agent_database,
    load_pending_excel_workbook,
    lookup_agent_email,
    match_pending_rows,
    names_match,
    parse_flexible_date,
    previous_calendar_date,
    promote_header_if_needed,
)


class TestEmailPendingVerification(unittest.TestCase):
    def test_doctor_name_from_filename_variants(self):
        self.assertEqual(
            "John Smith",
            extract_doctor_name_from_filename("Dr. John Smith.pdf"),
        )
        self.assertEqual(
            "John Smith",
            extract_doctor_name_from_filename("Dr John Smith.pdf"),
        )
        self.assertEqual(
            "John Smith",
            extract_doctor_name_from_filename("Dr._John_Smith_09-03-26.pdf"),
        )
        self.assertEqual(
            "Jane Doe",
            extract_doctor_name_from_filename("Daily - Dr. Jane Doe - Report.pdf"),
        )

    def test_printed_on_and_previous_date(self):
        printed = extract_printed_on_date("Header\nPrinted On: 9/3/26\nMore")
        self.assertEqual(date(2026, 9, 3), printed)
        self.assertEqual(date(2026, 9, 2), previous_calendar_date(printed))
        self.assertEqual(date(2026, 9, 3), parse_flexible_date("09/03/26"))

    def test_printed_on_accepts_label_typo_and_date_in_front(self):
        self.assertEqual(
            date(2026, 9, 3),
            extract_printed_on_date("Report\nPrintted On: 9/3/26\nBody"),
        )
        self.assertEqual(
            date(2026, 9, 3),
            extract_printed_on_date("9/3/26 Printed On:\nPatients"),
        )
        self.assertEqual(
            date(2026, 9, 3),
            extract_printed_on_date("Printed On:\n9/3/26"),
        )
        self.assertEqual(
            date(2026, 9, 3),
            extract_printed_on_date("Printed On:          09/03/2026"),
        )
        self.assertEqual(
            date(2026, 9, 3),
            extract_printed_on_from_words(
                [
                    {"text": "Printed", "x0": 400, "x1": 440, "top": 20},
                    {"text": "On:", "x0": 444, "x1": 468, "top": 20},
                    {"text": "9/3/26", "x0": 520, "x1": 560, "top": 20},
                ]
            ),
        )
        self.assertEqual(
            date(2026, 9, 3),
            extract_printed_on_from_words(
                [
                    {"text": "Printed", "x0": 400, "x1": 440, "top": 18},
                    {"text": "On:", "x0": 444, "x1": 468, "top": 20},
                    {"text": "9", "x0": 520, "x1": 528, "top": 22},
                    {"text": "/", "x0": 528, "x1": 532, "top": 22},
                    {"text": "3", "x0": 532, "x1": 538, "top": 22},
                    {"text": "/", "x0": 538, "x1": 542, "top": 22},
                    {"text": "26", "x0": 542, "x1": 556, "top": 22},
                ]
            ),
        )

    def test_filter_uses_entered_and_patient_columns(self):
        rows = [
            {
                "Patient": "Ada Lovelace",
                "Entered": "9/2/26",
                "Appointment": "9/3/26",
            },
            {
                "Patient": "Skip Print Day",
                "Entered": "9/3/26",
                "Appointment": "9/2/26",
            },
            {
                "Patient": "Older Visit",
                "Entered": "9/1/26",
                "Appointment": "9/2/26",
            },
        ]
        kept = filter_previous_date_rows(rows, date(2026, 9, 3))
        self.assertEqual(["Ada Lovelace"], [r["patient_name"] for r in kept])
        self.assertEqual("09/02/2026", kept[0]["row_date"])

    def test_finds_patient_and_entered_headers(self):
        table = [
            ["Office Header", None, None],
            ["Patient", "Chart", "Entered"],
            ["Ada Lovelace", "12", "9/2/26"],
            ["Skip Print Day", "13", "9/3/26"],
        ]
        body_start, headers = _find_patient_entered_header(table)
        self.assertEqual(2, body_start)
        self.assertTrue(any(h == "Patient" for h in headers))
        self.assertTrue(any(h == "Entered" for h in headers))
        patient, entered = _pick_patient_and_date(
            {"Patient": "Ada Lovelace", "Entered": "9/2/26", "Appointment": "9/3/26"}
        )
        self.assertEqual("Ada Lovelace", patient)
        self.assertEqual(date(2026, 9, 2), entered)

    def test_word_columns_read_patient_and_entered(self):
        words = [
            {"text": "Entered", "x0": 40, "x1": 90, "top": 80},
            {"text": "Patient", "x0": 140, "x1": 190, "top": 80},
            {"text": "Entered", "x0": 400, "x1": 450, "top": 80},
            {"text": "By", "x0": 452, "x1": 470, "top": 80},
            {"text": "9", "x0": 42, "x1": 50, "top": 100},
            {"text": "/", "x0": 50, "x1": 54, "top": 100},
            {"text": "2", "x0": 54, "x1": 60, "top": 100},
            {"text": "/", "x0": 60, "x1": 64, "top": 100},
            {"text": "26", "x0": 64, "x1": 78, "top": 100},
            {"text": "Ada", "x0": 142, "x1": 165, "top": 100},
            {"text": "Lovelace", "x0": 166, "x1": 220, "top": 100},
        ]
        columns = _find_patient_entered_columns(words)
        self.assertIsNotNone(columns)
        rows = _extract_patient_entered_from_words(words, columns)
        self.assertEqual(1, len(rows))
        self.assertEqual("Ada Lovelace", rows[0]["Patient"])
        self.assertEqual("09/02/2026", rows[0]["Entered"])

    def test_alerts_report_line_parser(self):
        text = """
Printed On: 9/4/2026
Date Entered Patient Billing Party
9/3/2026 Shifman, N/A N/A Meghan Totten
Amatoly
8/4/26 Nixon, Kevin N/A N/A Claudia Cacho
"""
        rows = _extract_alerts_report_rows(text)
        names = [row["Patient"] for row in rows]
        self.assertIn("Shifman, Amatoly", names)
        self.assertIn("Nixon, Kevin", names)

    def test_office_and_patient_match_group_by_agent(self):
        datasets = [
            {
                "doctor_name": "John Smith",
                "patients": [{"patient_name": "Ada Lovelace", "row_date": "09/02/2026"}],
            }
        ]
        allocation = pd.DataFrame(
            [
                {
                    "Office Name": "Dr. John Smith",
                    "Patient Name": "Lovelace, Ada",
                    "Agent Name": "Ayan Shaikh",
                    "Status": "Pending",
                },
                {
                    "Office Name": "Other Office",
                    "Patient Name": "Ada Lovelace",
                    "Agent Name": "Nobody",
                    "Status": "Skip",
                },
            ]
        )
        consolidate = pd.DataFrame(
            [
                {
                    "Office Name": "DR JOHN SMITH DDS",
                    "Patient Name": "Ada Lovelace",
                    "Agent Name": "Ayan Shaikh",
                    "Remark": "Verify",
                }
            ]
        )
        agents, by_agent = match_pending_rows(datasets, allocation, consolidate)
        self.assertEqual(1, len(agents))
        self.assertEqual("Ayan Shaikh", agents[0]["agent_name"])
        self.assertEqual(2, agents[0]["row_count"])
        self.assertEqual(2, len(by_agent["Ayan Shaikh"]))

    def test_excel_matches_pdf_patients_from_any_entered_date(self):
        datasets = [
            {
                "doctor_name": "Moore",
                "patients": collect_all_patient_rows(
                    [
                        {"Patient": "Nixon, Kevin", "Entered": "8/4/26"},
                        {"Patient": "Johnson, Greta", "Entered": "9/3/26"},
                    ]
                ),
            }
        ]
        allocation = pd.DataFrame(
            [
                {
                    "Office Name": "Dr. Moore",
                    "Patient Name": "Nixon, Kevin",
                    "Agent Name": "Saqib Sutar",
                },
                {
                    "Office Name": "Dr. Moore",
                    "Patient Name": "Johnson, Greta",
                    "Agent Name": "Saqib Sutar",
                },
            ]
        )
        agents, by_agent = match_pending_rows(datasets, allocation, None)
        self.assertEqual(1, len(agents))
        self.assertEqual(2, agents[0]["row_count"])
        self.assertEqual(2, len(by_agent["Saqib Sutar"]))

    def test_classify_pending_excel_label_from_filename(self):
        self.assertEqual(
            "Allocation Report",
            classify_pending_excel_label("Daily Allocation Report.xlsx"),
        )
        self.assertEqual(
            "Consolidate",
            classify_pending_excel_label("Email Consolidate 09-03.xlsx"),
        )
        self.assertEqual(
            "random-patients.xlsx",
            classify_pending_excel_label("random-patients.xlsx"),
        )

    def test_match_pending_rows_accepts_combined_excel_sources(self):
        datasets = [
            {
                "doctor_name": "Moore",
                "patients": [{"patient_name": "Nixon, Kevin", "row_date": "08/04/2026"}],
            }
        ]
        allocation = pd.DataFrame(
            [
                {
                    "Office Name": "Dr. Moore",
                    "Patient Name": "Nixon, Kevin",
                    "Agent Name": "Saqib Sutar",
                }
            ]
        )
        consolidate = pd.DataFrame(
            [
                {
                    "Office Name": "Dr. Moore",
                    "Patient Name": "Nixon, Kevin",
                    "Agent Name": "Ayan Shaikh",
                }
            ]
        )
        agents, by_agent = match_pending_rows(
            datasets,
            excel_sources=[
                {
                    "filename": "Allocation Report.xlsx",
                    "label": "Allocation Report",
                    "sheets": {"Main": allocation},
                },
                {
                    "filename": "Consolidate.xlsx",
                    "label": "Consolidate",
                    "sheets": {"Data": consolidate},
                },
            ],
        )
        self.assertEqual(2, len(agents))
        self.assertEqual(1, len(by_agent["Saqib Sutar"]))
        self.assertEqual(1, len(by_agent["Ayan Shaikh"]))
        self.assertEqual("Allocation Report", by_agent["Saqib Sutar"][0]["Source File"])
        self.assertEqual("Consolidate", by_agent["Ayan Shaikh"][0]["Source File"])

    def test_names_match_ignores_dr_title(self):
        self.assertTrue(names_match("Dr. John Smith", "John Smith"))
        self.assertTrue(names_match("Ada Lovelace", "Lovelace, Ada"))
        self.assertFalse(names_match("John Smith", "Jane Doe"))

    def test_excel_searches_all_sheets_not_just_first(self):
        datasets = [
            {
                "doctor_name": "Moore",
                "patients": collect_all_patient_rows(
                    [
                        {"Patient": "Nixon, Kevin", "Entered": "8/4/26"},
                        {"Patient": "Johnson, Greta", "Entered": "9/3/26"},
                    ]
                ),
            }
        ]
        summary = pd.DataFrame([{"Title": "Allocation Report", "Date": "9/4/26"}])
        detail = pd.DataFrame(
            [
                {
                    "Office Name": "Dr. Moore",
                    "Patient Name": "Nixon, Kevin",
                    "Agent Name": "Saqib Sutar",
                },
                {
                    "Office Name": "Dr. Moore",
                    "Patient Name": "Johnson, Greta",
                    "Agent Name": "Khurshidbanu Shaikh",
                },
            ]
        )
        agents, by_agent = match_pending_rows(
            datasets,
            {"Summary": summary, "Patients": detail},
            None,
        )
        self.assertEqual(2, len(agents))
        self.assertEqual(1, len(by_agent["Saqib Sutar"]))
        self.assertEqual(1, len(by_agent["Khurshidbanu Shaikh"]))
        self.assertEqual("Patients", by_agent["Saqib Sutar"][0]["Source Sheet"])

    def test_excel_promotes_header_below_title_rows(self):
        buried = pd.DataFrame(
            [
                ["Daily Allocation", None, None],
                ["Office Name", "Patient Name", "Agent Name"],
                ["Dr. Moore", "Nixon, Kevin", "Saqib Sutar"],
            ]
        )
        promoted = promote_header_if_needed(buried)
        datasets = [
            {
                "doctor_name": "Moore",
                "patients": [{"patient_name": "Nixon, Kevin", "row_date": "08/04/2026"}],
            }
        ]
        agents, by_agent = match_pending_rows(datasets, promoted, None)
        self.assertEqual(1, len(agents))
        self.assertEqual("Nixon, Kevin", by_agent["Saqib Sutar"][0]["Patient Name"])

    def test_load_pending_excel_workbook_reads_every_sheet(self):
        import os
        import tempfile

        handle, path = tempfile.mkstemp(suffix=".xlsx")
        os.close(handle)
        try:
            with pd.ExcelWriter(path, engine="openpyxl") as writer:
                pd.DataFrame([{"Cover": "Ignore"}]).to_excel(
                    writer, sheet_name="Cover", index=False
                )
                pd.DataFrame(
                    [
                        {
                            "Office Name": "Dr. Moore",
                            "Patient Name": "Nixon, Kevin",
                            "Agent Name": "Saqib Sutar",
                        }
                    ]
                ).to_excel(writer, sheet_name="Detail", index=False)
            sheets = load_pending_excel_workbook(path)
            self.assertIn("Cover", sheets)
            self.assertIn("Detail", sheets)
            datasets = [
                {
                    "doctor_name": "Moore",
                    "patients": [
                        {"patient_name": "Nixon, Kevin", "row_date": "08/04/2026"}
                    ],
                }
            ]
            agents, by_agent = match_pending_rows(datasets, sheets, None)
            self.assertEqual(1, len(agents))
            self.assertEqual("Detail", by_agent["Saqib Sutar"][0]["Source Sheet"])
        finally:
            if os.path.exists(path):
                os.remove(path)

    def test_lookup_agent_email_matches_table_name(self):
        staff = [
            {"agent_name": "Saqib Sutar", "email_id": "saqib@example.com"},
            {"agent_name": "Ayan Shaikh", "email_id": "ayan@example.com"},
        ]
        self.assertEqual(
            "saqib@example.com",
            lookup_agent_email(staff, "Saqib Sutar"),
        )
        attached = attach_agent_emails(
            [{"agent_name": "Ayan Shaikh", "row_count": 2}],
            staff,
        )
        self.assertEqual("ayan@example.com", attached[0]["email_id"])
        self.assertIsNone(lookup_agent_email(staff, "Nobody"))

    def test_load_agent_database_reads_agent_name_and_email_id(self):
        import os
        import tempfile

        handle, path = tempfile.mkstemp(suffix=".xlsx")
        os.close(handle)
        try:
            with pd.ExcelWriter(path, engine="openpyxl") as writer:
                pd.DataFrame([{"Cover": "Ignore"}]).to_excel(
                    writer, sheet_name="Cover", index=False
                )
                pd.DataFrame(
                    [
                        {
                            "Agent Name": "Saqib Sutar",
                            "Email id": "saqib@example.com",
                        },
                        {
                            "Agent Name": "Missing Email",
                            "Email id": "",
                        },
                    ]
                ).to_excel(writer, sheet_name="Main", index=False)
            staff = load_agent_database(path)
            self.assertEqual(1, len(staff))
            self.assertEqual("Saqib Sutar", staff[0]["agent_name"])
            self.assertEqual("saqib@example.com", staff[0]["email_id"])
        finally:
            if os.path.exists(path):
                os.remove(path)


if __name__ == "__main__":
    unittest.main()
