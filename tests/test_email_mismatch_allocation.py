import io
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd

import app as app_module
from app import (
    EMAIL_MISMATCH_TRACKER_RECIPIENTS,
    _detect_staff_email_column,
    _find_named_sheet,
    build_email_mismatch_consolidated,
    build_email_mismatch_pivot,
    build_email_mismatch_pivot_html,
    build_email_mismatch_slices,
)


def _alloc_row(patient_id, insurance_type, agent_name, extra=None):
    row = {
        "(PMS) Patient ID": patient_id,
        "Insurance Type": insurance_type,
        "Agent Name": agent_name,
        "Claim": extra or "x",
    }
    return row


class TestEmailMismatchAllocation(unittest.TestCase):
    def test_keeps_allocation_rows_missing_from_work_done(self):
        allocation = pd.DataFrame(
            [
                _alloc_row("1001", "PRIMARY", "Ada"),
                _alloc_row("1002", "SECONDARY", "Bea"),
            ]
        )
        work_done = pd.DataFrame(
            [
                _alloc_row("1001", "PRIMARY", "Ada"),
            ]
        )
        missing_df, rows_by_agent, agent_col = build_email_mismatch_slices(
            allocation, work_done
        )
        self.assertEqual(agent_col, "Agent Name")
        self.assertEqual(len(missing_df), 1)
        self.assertEqual(list(rows_by_agent), ["Bea"])
        self.assertEqual(len(rows_by_agent["Bea"]), 1)
        self.assertEqual(rows_by_agent["Bea"].iloc[0]["(PMS) Patient ID"], "1002")

    def test_same_patient_different_insurance_type_is_missing(self):
        allocation = pd.DataFrame(
            [
                _alloc_row("1001", "PRIMARY", "Ada"),
                _alloc_row("1001", "SECONDARY", "Ada"),
            ]
        )
        work_done = pd.DataFrame([_alloc_row("1001", "PRIMARY", "Ada")])
        missing_df, rows_by_agent, _ = build_email_mismatch_slices(
            allocation, work_done
        )
        self.assertEqual(len(missing_df), 1)
        self.assertEqual(missing_df.iloc[0]["Insurance Type"], "SECONDARY")
        self.assertEqual(list(rows_by_agent), ["Ada"])

    def test_normalizes_patient_id_and_insurance_type(self):
        allocation = pd.DataFrame([_alloc_row(1001.0, "primary", "Ada")])
        work_done = pd.DataFrame([_alloc_row("1001", "PRIMARY", "Ada")])
        missing_df, rows_by_agent, _ = build_email_mismatch_slices(
            allocation, work_done
        )
        self.assertEqual(len(missing_df), 0)
        self.assertEqual(rows_by_agent, {})

    def test_skips_blank_agent_names(self):
        allocation = pd.DataFrame(
            [
                _alloc_row("1001", "PRIMARY", ""),
                _alloc_row("1002", "PRIMARY", "Ada"),
            ]
        )
        work_done = pd.DataFrame([_alloc_row("9999", "PRIMARY", "Other")])
        missing_df, rows_by_agent, _ = build_email_mismatch_slices(
            allocation, work_done
        )
        self.assertEqual(len(missing_df), 2)
        self.assertEqual(list(rows_by_agent), ["Ada"])

    def test_requires_compare_columns(self):
        allocation = pd.DataFrame([{"Agent Name": "Ada", "Claim": "x"}])
        work_done = pd.DataFrame(
            [{"(PMS) Patient ID": "1", "Insurance Type": "PRIMARY"}]
        )
        with self.assertRaisesRegex(ValueError, "Allocation sheet"):
            build_email_mismatch_slices(allocation, work_done)

    def test_finds_allocation_and_work_done_sheets(self):
        sheets = {
            " allocation ": pd.DataFrame([{"a": 1}]),
            "WORK DONE": pd.DataFrame([{"b": 2}]),
        }
        alloc_name, alloc_df = _find_named_sheet(sheets, "Allocation")
        work_name, work_df = _find_named_sheet(sheets, "Work Done")
        self.assertEqual(alloc_name.strip().lower(), "allocation")
        self.assertEqual(work_name.strip().lower(), "work done")
        self.assertIsNotNone(alloc_df)
        self.assertIsNotNone(work_df)

    def test_staff_email_column_prefers_exact_email(self):
        df = pd.DataFrame(
            columns=["Agent Name", "Email id", "Email", "Notes"]
        )
        self.assertEqual(_detect_staff_email_column(df), "Email")
        df_id_only = pd.DataFrame(columns=["Agent Name", "Email id"])
        self.assertEqual(_detect_staff_email_column(df_id_only), "Email id")

    def test_pivot_includes_only_agents_with_email(self):
        pivot = build_email_mismatch_pivot(
            [
                {"agent_name": "Ada", "email_id": "ada@example.com", "row_count": 3},
                {"agent_name": "Bea", "email_id": None, "row_count": 5},
                {"agent_name": "Cara", "email_id": "  ", "row_count": 2},
            ]
        )
        self.assertEqual(pivot, [{"agent_name": "Ada", "count": 3}])
        html = build_email_mismatch_pivot_html(pivot)
        self.assertIn("Agent Name", html)
        self.assertIn("Count of Agent Name", html)
        self.assertIn("Ada", html)
        self.assertIn(">3<", html)
        self.assertIn("Grand Total", html)
        self.assertNotIn("Bea", html)

    def test_consolidated_includes_only_emailed_agent_rows(self):
        rows_by_agent = {
            "Ada": pd.DataFrame([_alloc_row("1002", "SECONDARY", "Ada")]),
            "Bea": pd.DataFrame([_alloc_row("1003", "PRIMARY", "Bea")]),
        }
        combined, tracker = build_email_mismatch_consolidated(
            [
                {"agent_name": "Ada", "email_id": "ada@example.com", "row_count": 1},
                {"agent_name": "Bea", "email_id": None, "row_count": 1},
            ],
            rows_by_agent,
        )
        self.assertEqual(len(combined), 1)
        self.assertEqual(combined.iloc[0]["Agent Name"], "Ada")
        self.assertEqual(list(tracker["Agent Name"]), ["Ada", "Grand Total"])
        self.assertEqual(list(tracker["Count of Agent Name"]), [1, 1])


class TestEmailMismatchTabRoutes(unittest.TestCase):
    def setUp(self):
        app_module.email_mismatch_staff_details = None
        app_module.email_mismatch_staff_filename = None
        app_module.email_mismatch_allocation_filename = None
        app_module.email_mismatch_missing_df = None
        app_module.email_mismatch_rows_by_agent = None
        app_module.email_mismatch_agents_list = None
        app_module.email_mismatch_pivot = None
        app_module.email_mismatch_pivot_total = 0
        app_module.email_mismatch_sent = set()
        app_module.email_mismatch_tracker_sent = False

    def tearDown(self):
        self.setUp()

    def _admin_client(self):
        fake_user = SimpleNamespace(role="admin", id=1, name="Admin", username="admin")
        empty = []
        patches = [
            patch.object(app_module, "get_user_by_username", return_value=fake_user),
            patch.object(app_module, "get_all_agent_work_files", return_value=empty),
            patch.object(app_module, "get_day_shift_files", return_value=empty),
            patch.object(app_module, "get_night_shift_files", return_value=empty),
            patch.object(app_module, "get_ntbp_files", return_value=empty),
            patch.object(app_module, "get_qcp_files", return_value=empty),
            patch.object(app_module, "get_daily_consolidate_files", return_value=empty),
            patch.object(app_module, "get_nh_files", return_value=empty),
            patch.object(app_module, "get_web_ar_files", return_value=empty),
            patch.object(app_module, "get_ortho_files", return_value=empty),
            patch.object(app_module, "get_dental_ar_files", return_value=empty),
            patch.object(app_module, "get_ev_agent_files", return_value=empty),
            patch.object(app_module, "get_payment_list_pp_files", return_value=empty),
            patch.object(app_module, "get_ar_production_daily_files", return_value=empty),
            patch.object(app_module, "get_dental_bv_agent_files", return_value=empty),
            patch.object(app_module, "get_mis_checklist_files", return_value=empty),
        ]
        for item in patches:
            item.start()
        self.addCleanup(lambda: [item.stop() for item in patches])
        return app_module.app.test_client()

    def test_mismatch_tab_renders(self):
        with self._admin_client() as client:
            with client.session_transaction() as sess:
                sess["user_id"] = "admin"
                sess["user_role"] = "admin"
            resp = client.get("/?menu=email-allocation&tab=mismatch")
            self.assertEqual(200, resp.status_code)
            html = resp.get_data(as_text=True)
            self.assertIn("email-tab-mismatch", html)
            self.assertIn("Email Mismatch allocation data", html)
            self.assertIn("upload_email_mismatch_staff", html)
            self.assertIn("upload_email_mismatch_allocation", html)
            self.assertIn("switchEmailTab('mismatch')", html)
            self.assertIn("send_email_mismatch_tracker", html)

    def test_upload_staff_and_allocation_lists_missing_agent(self):
        staff_buf = io.BytesIO()
        pd.DataFrame(
            [{"Agent Name": "Ada", "Email": "ada@example.com"}]
        ).to_excel(staff_buf, index=False)
        staff_buf.seek(0)

        alloc_buf = io.BytesIO()
        with pd.ExcelWriter(alloc_buf, engine="openpyxl") as writer:
            pd.DataFrame(
                [
                    {
                        "(PMS) Patient ID": "1001",
                        "Insurance Type": "PRIMARY",
                        "Agent Name": "Ada",
                    },
                    {
                        "(PMS) Patient ID": "1002",
                        "Insurance Type": "SECONDARY",
                        "Agent Name": "Ada",
                    },
                ]
            ).to_excel(writer, sheet_name="Allocation", index=False)
            pd.DataFrame(
                [
                    {
                        "(PMS) Patient ID": "1001",
                        "Insurance Type": "PRIMARY",
                        "Agent Name": "Ada",
                    }
                ]
            ).to_excel(writer, sheet_name="Work Done", index=False)
        alloc_buf.seek(0)

        with self._admin_client() as client:
            with client.session_transaction() as sess:
                sess["user_id"] = "admin"
                sess["user_role"] = "admin"
            staff_resp = client.post(
                "/upload_email_mismatch_staff",
                data={"file": (staff_buf, "staff.xlsx")},
                content_type="multipart/form-data",
                follow_redirects=True,
            )
            self.assertEqual(200, staff_resp.status_code)
            alloc_resp = client.post(
                "/upload_email_mismatch_allocation",
                data={"file": (alloc_buf, "alloc.xlsx")},
                content_type="multipart/form-data",
                follow_redirects=True,
            )
            self.assertEqual(200, alloc_resp.status_code)
            html = alloc_resp.get_data(as_text=True)
            self.assertIn("Missing Allocation Rows by Agent", html)
            self.assertIn("Ada", html)
            self.assertIn("ada@example.com", html)
            self.assertIn(">1<", html)
            view = client.post(
                "/get_email_mismatch_agent_data",
                json={"agent_name": "Ada"},
            )
            payload = view.get_json()
            self.assertTrue(payload["success"])
            self.assertEqual(1, len(payload["rows"]))
            self.assertEqual("1002", str(payload["rows"][0]["(PMS) Patient ID"]))
            self.assertIn("Mismatch Tracker Pivot", html)
            self.assertIn("Count of Agent Name", html)
            self.assertIn("Send Tracker", html)
            self.assertIn("Download Consolidated", html)
            self.assertIn("/download_email_mismatch_consolidated", html)

            download = client.post("/download_email_mismatch_consolidated")
            self.assertEqual(200, download.status_code)
            self.assertIn(
                "spreadsheetml",
                download.headers.get("Content-Type", ""),
            )
            downloaded = pd.read_excel(io.BytesIO(download.data), sheet_name=None)
            self.assertIn("Consolidated", downloaded)
            self.assertIn("Tracker", downloaded)
            self.assertEqual(len(downloaded["Consolidated"]), 1)
            self.assertEqual(
                str(downloaded["Consolidated"].iloc[0]["(PMS) Patient ID"]),
                "1002",
            )

            with patch.object(
                app_module, "send_email_with_resend", return_value=(True, "ok")
            ) as send_mock:
                tracker = client.post("/send_email_mismatch_tracker", json={})
            tracker_payload = tracker.get_json()
            self.assertTrue(tracker_payload["success"])
            self.assertIn(EMAIL_MISMATCH_TRACKER_RECIPIENTS[0], tracker_payload["message"])
            send_mock.assert_called_once()
            self.assertEqual(
                send_mock.call_args.kwargs["to_email"],
                EMAIL_MISMATCH_TRACKER_RECIPIENTS,
            )
            self.assertIn("Ada", send_mock.call_args.kwargs["html_content"])
            self.assertIn("Count of Agent Name", send_mock.call_args.kwargs["html_content"])
            self.assertTrue(app_module.email_mismatch_tracker_sent)


if __name__ == "__main__":
    unittest.main()
