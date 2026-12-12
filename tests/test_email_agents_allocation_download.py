import io
import unittest

import pandas as pd
from openpyxl import load_workbook

import app as app_module


class TestDownloadEmailAgentsAllocation(unittest.TestCase):
    def setUp(self):
        self.app = app_module.app
        self.app.config["TESTING"] = True
        self.client = self.app.test_client()
        self._prev_data = app_module.email_allocation_data
        self._prev_agents = app_module.email_allocation_agents_list
        app_module.email_allocation_data = None
        app_module.email_allocation_agents_list = None

    def tearDown(self):
        app_module.email_allocation_data = self._prev_data
        app_module.email_allocation_agents_list = self._prev_agents

    def _admin(self):
        with self.client.session_transaction() as sess:
            sess["user_id"] = 1
            sess["user_role"] = "admin"
            sess["user_name"] = "Admin"

    def test_requires_allocation_file(self):
        self._admin()
        resp = self.client.post("/download_email_agents_allocation")
        self.assertEqual(400, resp.status_code)
        self.assertIn("allocation file", (resp.get_json() or {}).get("error", "").lower())

    def test_downloads_all_agent_rows_with_imagen_link(self):
        self._admin()
        app_module.email_allocation_data = pd.DataFrame(
            [
                {
                    "Agent Name": "Ada",
                    "Patient Name": "Pat",
                    "(PMS) Patient ID": "1",
                },
                {
                    "Agent Name": "Bea",
                    "Patient Name": "Ann",
                    "(PMS) Patient ID": "2",
                },
            ]
        )
        resp = self.client.post(
            "/download_email_agents_allocation",
            data={"allocation_channel": "imagen_day_shift"},
        )
        self.assertEqual(200, resp.status_code)
        self.assertIn(
            "spreadsheetml",
            resp.headers.get("Content-Type", ""),
        )
        workbook = load_workbook(io.BytesIO(resp.data))
        self.assertEqual(workbook.sheetnames, ["Allocation"])
        sheet = workbook["Allocation"]
        headers = [cell.value for cell in sheet[1]]
        self.assertIn("Agent Name", headers)
        self.assertIn("Patient Name", headers)
        self.assertIn("Link", headers)
        self.assertEqual(sheet.max_row, 3)
        agent_col = headers.index("Agent Name") + 1
        agents = {sheet.cell(2, agent_col).value, sheet.cell(3, agent_col).value}
        self.assertEqual(agents, {"Ada", "Bea"})

    def test_ev_channel_does_not_add_link(self):
        self._admin()
        app_module.email_allocation_data = pd.DataFrame(
            [{"Agent Name": "Ada", "Patient Name": "Pat", "(PMS) Patient ID": "1"}]
        )
        resp = self.client.post(
            "/download_email_agents_allocation",
            data={"allocation_channel": "ev"},
        )
        self.assertEqual(200, resp.status_code)
        sheet = load_workbook(io.BytesIO(resp.data))["Allocation"]
        headers = [cell.value for cell in sheet[1]]
        self.assertNotIn("Link", headers)

    def test_download_button_shown_when_agents_list_exists(self):
        self._admin()
        app_module.email_allocation_agents_list = [
            {"agent_name": "Ada", "email_id": "ada@example.com"}
        ]
        html = self.client.get("/?menu=email-allocation").get_data(as_text=True)
        self.assertIn("download-email-agents-allocation-btn", html)
        self.assertIn("/download_email_agents_allocation", html)
