import io
import unittest
from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
from openpyxl import load_workbook

import dropbox_upload_status as dus


class FakeFolderExists(Exception):
    def __str__(self):
        return "path/conflict/folder"


class FakeNotFound(Exception):
    def __str__(self):
        return "not_found"


class ListResult:
    def __init__(self, entries, has_more=False, cursor=None):
        self.entries = entries
        self.has_more = has_more
        self.cursor = cursor


class FakeDropbox:
    def __init__(self):
        self.folders = set()
        self.files = {}
        self.create_calls = []
        self.delete_calls = []

    def files_create_folder_v2(self, path):
        self.create_calls.append(path)
        if path in self.folders:
            raise FakeFolderExists()
        self.folders.add(path)
        self.files.setdefault(path, [])

    def files_list_folder(self, path):
        if path not in self.folders and path not in self.files:
            raise FakeNotFound()
        names = self.files.get(path, [])
        return ListResult([SimpleNamespace(name=name) for name in names])

    def files_list_folder_continue(self, cursor):
        return ListResult([])

    def files_delete_v2(self, path):
        self.delete_calls.append(path)


def _alloc_df():
    return pd.DataFrame(
        [
            {
                "Agent Name": "Jane Agent",
                "Patient Name": "Joslin, Cendy",
                "(PMS) Patient ID": 67890.0,
            },
            {
                "Agent Name": "Jane Agent",
                "Patient Name": "Jane Doe",
                "(PMS) Patient ID": "00123",
            },
            {
                "Agent Name": "Other Agent",
                "Patient Name": "Skip Me",
                "(PMS) Patient ID": "999",
            },
            {
                "Agent Name": "Jane Agent",
                "Patient Name": "",
                "(PMS) Patient ID": None,
            },
        ]
    )


class TestDayShiftFolders(unittest.TestCase):
    def test_folder_path_uses_english_month_and_padded_day(self):
        path = dus.agent_folder_path(date(2026, 12, 5), "Jane Agent")
        self.assertEqual(
            path, "/Imagen Allocation/2026/December/05/Jane Agent-D"
        )

    def test_folder_name_uses_shift_suffix(self):
        self.assertEqual(
            dus.agent_folder_name("test_name", "imagen_day_shift"),
            "test_name-D",
        )
        self.assertEqual(
            dus.agent_folder_name("test_name", "imagen_night_shift"),
            "test_name-N",
        )
        self.assertEqual(
            dus.agent_folder_path(
                date(2026, 12, 5), "test_name", "imagen_day_shift"
            ),
            "/Imagen Allocation/2026/December/05/test_name-D",
        )
        self.assertEqual(
            dus.agent_folder_path(
                date(2026, 12, 5), "test_name", "imagen_night_shift"
            ),
            "/Imagen Allocation/2026/December/05/test_name-N",
        )

    def test_does_not_include_root_in_create_list(self):
        paths = dus.folder_paths_to_create(date(2026, 12, 5), "Jane Agent")
        self.assertNotIn("/Imagen Allocation", paths)
        self.assertEqual(
            paths,
            [
                "/Imagen Allocation/2026",
                "/Imagen Allocation/2026/December",
                "/Imagen Allocation/2026/December/05",
                "/Imagen Allocation/2026/December/05/Jane Agent-D",
            ],
        )

    def test_creates_missing_folders_and_existing_is_not_an_error(self):
        client = FakeDropbox()
        client.folders.add("/Imagen Allocation/2026")
        created = dus.ensure_agent_day_folders(
            client, date(2026, 12, 5), "Jane Agent"
        )
        self.assertIn("/Imagen Allocation/2026/December", created)
        self.assertIn(
            "/Imagen Allocation/2026/December/05/Jane Agent-D", created
        )
        dus.ensure_agent_day_folders(client, date(2026, 12, 5), "Jane Agent")
        self.assertEqual(client.delete_calls, [])

    def test_second_send_does_not_delete_or_replace_remote_files(self):
        client = FakeDropbox()
        report_date = date(2026, 12, 5)
        dus.ensure_agent_day_folders(client, report_date, "Jane Agent")
        folder = dus.agent_folder_path(report_date, "Jane Agent")
        client.files[folder] = ["already-there-67890-BV.pdf"]
        dus.ensure_agent_day_folders(client, report_date, "Jane Agent")
        self.assertEqual(client.files[folder], ["already-there-67890-BV.pdf"])
        self.assertEqual(client.delete_calls, [])

    def test_only_day_shift_channel_is_tracked(self):
        self.assertTrue(dus.is_day_shift_channel("imagen_day_shift"))
        self.assertFalse(dus.is_day_shift_channel("imagen_night_shift"))
        self.assertFalse(dus.is_day_shift_channel("imagen_ntbp"))
        self.assertFalse(dus.is_day_shift_channel("general"))
        self.assertFalse(dus.is_day_shift_channel("ev"))

    def test_upload_status_channels_include_imagen_shifts(self):
        self.assertTrue(dus.is_upload_status_channel("imagen_day_shift"))
        self.assertTrue(dus.is_upload_status_channel("imagen_night_shift"))
        self.assertTrue(dus.is_upload_status_channel("imagen_ntbp"))
        self.assertTrue(dus.is_upload_status_channel("imagen_daily_consolidate"))
        self.assertFalse(dus.is_upload_status_channel("ev"))
        self.assertFalse(dus.is_upload_status_channel("dental_bv"))
        self.assertFalse(dus.is_upload_status_channel("nh"))
        self.assertFalse(dus.is_upload_status_channel("general"))


class TestExpectedPatients(unittest.TestCase):
    def test_extracts_name_and_normalizes_id(self):
        rows = dus.extract_expected_patient_rows(_alloc_df(), "Jane Agent")
        self.assertEqual(
            rows,
            [
                {"patient_name": "Joslin, Cendy", "patient_id": "67890"},
                {"patient_name": "Jane Doe", "patient_id": "00123"},
            ],
        )

    def test_keeps_leading_zeros(self):
        df = pd.DataFrame(
            [
                {
                    "Agent Name": "Ada",
                    "Patient Name": "Pat",
                    "(PMS) Patient ID": "00123",
                }
            ]
        )
        rows = dus.extract_expected_patient_rows(df, "Ada")
        self.assertEqual(rows[0]["patient_id"], "00123")

    def test_replace_saved_rows_for_same_agent_and_date(self):
        session = MagicMock()
        query = session.query.return_value
        filtered = query.filter_by.return_value
        model = MagicMock()
        first = [
            {"patient_name": "Old", "patient_id": "1"},
        ]
        dus.replace_saved_expectation_rows(
            session, model, date(2026, 12, 5), "Jane Agent", first
        )
        query.filter_by.assert_called_with(
            report_date=date(2026, 12, 5),
            agent_name="Jane Agent",
            channel="imagen_day_shift",
        )
        filtered.delete.assert_called_once()
        session.commit.assert_called()
        session.add.reset_mock()
        filtered.delete.reset_mock()
        second = [
            {"patient_name": "New", "patient_id": "2"},
            {"patient_name": "Also", "patient_id": "3"},
        ]
        dus.replace_saved_expectation_rows(
            session, model, date(2026, 12, 5), "Jane Agent", second
        )
        filtered.delete.assert_called_once()
        self.assertEqual(session.add.call_count, 2)

    def test_replace_saved_rows_is_scoped_to_channel(self):
        session = MagicMock()
        query = session.query.return_value
        model = MagicMock()
        dus.replace_saved_expectation_rows(
            session,
            model,
            date(2026, 12, 5),
            "Jane Agent",
            [{"patient_name": "Pat", "patient_id": "1"}],
            channel="imagen_night_shift",
        )
        query.filter_by.assert_called_with(
            report_date=date(2026, 12, 5),
            agent_name="Jane Agent",
            channel="imagen_night_shift",
        )
        self.assertEqual(model.call_args.kwargs["channel"], "imagen_night_shift")
        self.assertEqual(model.call_args.kwargs["patient_id"], "1")


class TestPdfPresent(unittest.TestCase):
    def test_bv_and_ev_match_same_id(self):
        self.assertEqual(
            dus.pdf_present_label(
                "67890",
                ["Joslin, Cendy-Paramount DentalHRI-67890-BV.pdf"],
            ),
            "YES",
        )
        self.assertEqual(
            dus.pdf_present_label(
                "67890",
                ["Jane Doe-Aetna-67890-ev.pdf"],
            ),
            "YES",
        )

    def test_hyphen_in_saved_id_matches_file_piece_without_hyphen(self):
        self.assertEqual(
            dus.normalize_id_for_compare("AB-12345"),
            dus.normalize_id_for_compare("AB12345"),
        )
        self.assertEqual(
            dus.pdf_present_label(
                "AB-12345",
                ["Jane Doe-Aetna-AB12345-BV.pdf"],
            ),
            "YES",
        )
        self.assertEqual(
            dus.pdf_present_label(
                "AB-12345",
                ["Jane Doe-Aetna-AB12345-EV.pdf"],
            ),
            "YES",
        )
        self.assertEqual(
            dus.pdf_present_label(
                "AB–12345",
                ["Jane Doe-Aetna-AB12345-BV.pdf"],
            ),
            "YES",
        )

    def test_file_in_another_agent_folder_is_no(self):
        saved = [
            {
                "agent_name": "Jane Agent",
                "patient_name": "Pat",
                "patient_id": "67890",
            }
        ]
        files_by_agent = {
            "Jane Agent": [],
            "Other Agent": ["Jane Doe-Aetna-67890-BV.pdf"],
        }
        rows = dus.build_report_rows(saved, files_by_agent)
        self.assertEqual(rows[0]["pdf_present"], "NO")

    def test_name_without_id_ending_is_no(self):
        self.assertEqual(
            dus.pdf_present_label("67890", ["Nolan, Allison-Guardian.pdf"]),
            "NO",
        )
        self.assertEqual(
            dus.pdf_present_label("67890", ["67890-BV (1).pdf"]),
            "NO",
        )

    def test_blank_id_and_leading_zeros_do_not_match(self):
        self.assertEqual(dus.pdf_present_label("", ["x-67890-BV.pdf"]), "NO")
        self.assertEqual(
            dus.pdf_present_label("00123", ["Jane Doe-Aetna-123-BV.pdf"]),
            "NO",
        )

    def test_same_id_on_two_rows_is_yes_for_both(self):
        saved = [
            {"agent_name": "Ada", "patient_name": "A", "patient_id": "1001"},
            {"agent_name": "Ada", "patient_name": "A", "patient_id": "1001"},
        ]
        files_by_agent = {"Ada": ["A-Payer-1001-EV.pdf"]}
        rows = dus.build_report_rows(saved, files_by_agent)
        self.assertEqual([row["pdf_present"] for row in rows], ["YES", "YES"])


class TestWorkbook(unittest.TestCase):
    def test_one_sheet_four_columns_patient_id_text(self):
        rows = dus.build_report_rows(
            [
                {
                    "agent_name": "Bea",
                    "patient_name": "Zed",
                    "patient_id": "00123",
                },
                {
                    "agent_name": "Ada",
                    "patient_name": "Ann",
                    "patient_id": "67890",
                },
            ],
            {
                "Ada": ["Ann-Aetna-67890-BV.pdf"],
                "Bea": [],
            },
        )
        payload = dus.build_report_workbook_bytes(rows)
        workbook = load_workbook(io.BytesIO(payload))
        self.assertEqual(workbook.sheetnames, ["Upload Status"])
        sheet = workbook["Upload Status"]
        headers = [cell.value for cell in sheet[1]]
        self.assertEqual(
            headers, ["Agent Name", "Patient Name", "Patient ID", "PDF Present"]
        )
        self.assertEqual(sheet.cell(2, 1).value, "Ada")
        self.assertEqual(sheet.cell(2, 4).value, "YES")
        self.assertEqual(sheet.cell(3, 1).value, "Bea")
        self.assertEqual(sheet.cell(3, 3).value, "00123")
        self.assertEqual(sheet.cell(3, 3).number_format, "@")
        self.assertEqual(sheet.cell(3, 4).value, "NO")
        self.assertEqual(
            dus.report_download_name(date(2026, 12, 5)),
            "Upload Status 12-05-2026.xlsx",
        )


class TestAfterSend(unittest.TestCase):
    def test_night_shift_send_creates_n_folder(self):
        session = MagicMock()
        model = MagicMock()
        client = FakeDropbox()
        error = dus.after_successful_day_shift_send(
            session,
            model,
            _alloc_df(),
            "Jane Agent",
            date(2026, 12, 5),
            client=client,
            channel="imagen_night_shift",
        )
        self.assertIsNone(error)
        session.query.return_value.filter_by.assert_called_with(
            report_date=date(2026, 12, 5),
            agent_name="Jane Agent",
            channel="imagen_night_shift",
        )
        self.assertIn(
            "/Imagen Allocation/2026/December/05/Jane Agent-N",
            client.folders,
        )
        self.assertNotIn(
            "/Imagen Allocation/2026/December/05/Jane Agent-D",
            client.folders,
        )

    def test_ntbp_and_daily_consolidate_create_folders(self):
        expected = {
            "imagen_ntbp": "/Imagen Allocation/2026/December/05/Jane Agent-NTBP",
            "imagen_daily_consolidate": (
                "/Imagen Allocation/2026/December/05/Jane Agent-DC"
            ),
        }
        for channel, folder in expected.items():
            session = MagicMock()
            model = MagicMock()
            client = FakeDropbox()
            error = dus.after_successful_day_shift_send(
                session,
                model,
                _alloc_df(),
                "Jane Agent",
                date(2026, 12, 5),
                client=client,
                channel=channel,
            )
            self.assertIsNone(error, channel)
            session.query.return_value.filter_by.assert_called_with(
                report_date=date(2026, 12, 5),
                agent_name="Jane Agent",
                channel=channel,
            )
            self.assertIn(folder, client.folders)

    def test_saves_rows_then_creates_folders(self):
        session = MagicMock()
        model = MagicMock()
        client = FakeDropbox()
        error = dus.after_successful_day_shift_send(
            session,
            model,
            _alloc_df(),
            "Jane Agent",
            date(2026, 12, 5),
            client=client,
        )
        self.assertIsNone(error)
        session.query.return_value.filter_by.assert_called_with(
            report_date=date(2026, 12, 5),
            agent_name="Jane Agent",
            channel="imagen_day_shift",
        )
        self.assertIn(
            "/Imagen Allocation/2026/December/05/Jane Agent-D",
            client.folders,
        )

    def test_dropbox_error_does_not_block_saved_rows(self):
        session = MagicMock()
        model = MagicMock()

        class Boom(FakeDropbox):
            def files_create_folder_v2(self, path):
                raise RuntimeError("Dropbox down")

        error = dus.after_successful_day_shift_send(
            session,
            model,
            _alloc_df(),
            "Jane Agent",
            date(2026, 12, 5),
            client=Boom(),
        )
        self.assertIn("Dropbox down", error)
        session.commit.assert_called()


if __name__ == "__main__":
    unittest.main()
