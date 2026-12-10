import os
import time
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

import app as app_module


class TestImagenBackgroundJob(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir_patch = patch.object(
            app_module, "_imagen_job_dir", lambda: self.tmp.name
        )
        self.dir_patch.start()
        self._old_data = app_module.data_file_data
        self._old_alloc = app_module.allocation_data
        self._old_result = app_module.processing_result

    def tearDown(self):
        app_module.data_file_data = self._old_data
        app_module.allocation_data = self._old_alloc
        app_module.processing_result = self._old_result
        self.dir_patch.stop()
        self.tmp.cleanup()

    def test_download_ready_only_when_status_ready_and_xlsx_exists(self):
        self.assertFalse(app_module._imagen_result_file_ready())
        app_module._write_imagen_job_status({"status": "ready", "message": "done"})
        self.assertFalse(app_module._imagen_result_file_ready())
        pd.DataFrame({"A": [1]}).to_excel(app_module._imagen_job_xlsx_path(), index=False)
        self.assertTrue(app_module._imagen_result_file_ready())
        app_module._write_imagen_job_status({"status": "running", "job_id": "x"})
        self.assertFalse(app_module._imagen_result_file_ready())
        app_module._clear_imagen_job_files()
        self.assertFalse(app_module._imagen_result_file_ready())

    def test_build_xlsx_accepts_integer_column_names(self):
        dest = app_module._imagen_job_xlsx_path()
        sheets = {
            "Sheet1": pd.DataFrame(
                {
                    0: [1],
                    "Appointment Date": ["10/06/2026"],
                    "Agent Name": ["A"],
                }
            )
        }
        app_module._build_and_save_imagen_xlsx(sheets, None, dest)
        self.assertTrue(os.path.exists(dest))

    def test_build_xlsx_drops_team_leader_column(self):
        dest = app_module._imagen_job_xlsx_path()
        sheets = {
            "Sheet1": pd.DataFrame(
                {
                    "Appointment Date": ["10/06/2026"],
                    "Agent Name": ["A"],
                    "Supervisor": ["Sam"],
                    "Team Leader": ["Pat"],
                }
            )
        }
        app_module._build_and_save_imagen_xlsx(sheets, None, dest)
        exported = pd.read_excel(dest)
        self.assertNotIn("Team Leader", list(exported.columns))
        self.assertIn("Supervisor", list(exported.columns))
        self.assertEqual("Allocation Date", list(exported.columns)[0])

    def test_build_xlsx_puts_existing_allocation_date_first(self):
        dest = app_module._imagen_job_xlsx_path()
        sheets = {
            "Sheet1": pd.DataFrame(
                {
                    "Agent Name": ["A"],
                    "Appointment Date": ["10/06/2026"],
                    "Allocation Date": ["2026-10-17"],
                }
            )
        }
        app_module._build_and_save_imagen_xlsx(sheets, None, dest)
        exported = pd.read_excel(dest, dtype=str)
        self.assertEqual("Allocation Date", list(exported.columns)[0])
        alloc_val = exported.loc[0, "Allocation Date"]
        self.assertTrue(pd.isna(alloc_val) or str(alloc_val).strip() in {"", "nan"})

    def test_build_xlsx_creates_allocation_date_when_missing(self):
        dest = app_module._imagen_job_xlsx_path()
        sheets = {
            "Sheet1": pd.DataFrame(
                {
                    "Appointment Date": ["10/06/2026"],
                    "Agent Name": ["A"],
                }
            )
        }
        app_module._build_and_save_imagen_xlsx(sheets, None, dest)
        exported = pd.read_excel(dest, dtype=str)
        self.assertEqual("Allocation Date", list(exported.columns)[0])
        alloc_val = exported.loc[0, "Allocation Date"]
        self.assertTrue(pd.isna(alloc_val) or str(alloc_val).strip() in {"", "nan"})

    def test_process_files_returns_immediately_and_serves_saved_xlsx(self):
        processed = pd.DataFrame(
            {"Agent Name": ["A"], "Priority Status": ["Third Priority"]}
        )

        def slow_match(*args, **kwargs):
            time.sleep(0.4)
            return "<h3>✅ Imagen Allocation Complete</h3>", processed

        def fake_save(sheets, agent_allocs, dest):
            pd.DataFrame({"A": [1]}).to_excel(dest, index=False)

        app_module.data_file_data = {"Sheet1": processed.copy()}
        app_module.allocation_data = {
            "main": pd.DataFrame([{"Agent Name": "A", "CC": 10}])
        }

        with patch.object(
            app_module, "process_allocation_files_with_dates", slow_match
        ), patch.object(app_module, "_build_and_save_imagen_xlsx", fake_save):
            with app_module.app.test_client() as client:
                with client.session_transaction() as sess:
                    sess["user_id"] = "admin@example.com"
                    sess["user_role"] = "admin"

                started = time.time()
                resp = client.post(
                    "/process_files",
                    data={
                        "current_menu": "allocations",
                        "current_submenu": "image-allocation",
                    },
                    headers={"Accept": "application/json"},
                )
                elapsed = time.time() - started
                self.assertLess(elapsed, 0.25)
                self.assertEqual(202, resp.status_code)
                self.assertEqual("running", resp.get_json()["status"])

                ready = False
                last_status = None
                for _ in range(40):
                    last_status = client.get("/imagen_allocation_status").get_json()
                    if last_status.get("ready"):
                        ready = True
                        break
                    time.sleep(0.05)
                self.assertTrue(ready, msg=last_status)

                download = client.post("/download_result")
                self.assertEqual(200, download.status_code)
                self.assertIn(
                    "spreadsheetml",
                    download.headers.get("Content-Type", ""),
                )


class TestAppCrashLog(unittest.TestCase):
    def test_crash_log_includes_last_action_and_user_name(self):
        import io
        from contextlib import redirect_stdout

        buf = io.StringIO()
        with app_module.app.test_request_context("/process_files", method="POST"):
            app_module.session["user_id"] = "amir"
            app_module.session["user_name"] = "Amir Mursal"
            app_module.session["user_role"] = "admin"
            app_module.session["user_email"] = "amir@example.com"
            with redirect_stdout(buf):
                try:
                    raise RuntimeError("forced crash")
                except RuntimeError as exc:
                    app_module._log_app_crash(exc)
        text = buf.getvalue()
        self.assertIn("[AppCrash]", text)
        self.assertIn("POST /process_files", text)
        self.assertIn("Amir Mursal", text)
        self.assertIn("amir", text)
        self.assertIn("admin", text)
        self.assertIn("RuntimeError", text)
