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


class FolderMetadata:
    def __init__(self, name):
        self.name = name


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

    def files_list_folder(self, path, recursive=False):
        prefix = path.rstrip("/") + "/"
        child_folders = []
        seen = set()
        for folder in sorted(self.folders):
            if not folder.startswith(prefix):
                continue
            child = folder[len(prefix) :].split("/")[0]
            if child and child not in seen:
                seen.add(child)
                child_folders.append(child)
        file_names = list(self.files.get(path, []))
        if (
            path not in self.folders
            and path not in self.files
            and not child_folders
        ):
            raise FakeNotFound()
        entries = [FolderMetadata(name) for name in child_folders]
        entries.extend(SimpleNamespace(name=name) for name in file_names)
        return ListResult(entries)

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

    def test_reuses_existing_unsuffixed_agent_folder(self):
        client = FakeDropbox()
        report_date = date(2026, 12, 5)
        legacy = dus.unsuffixed_agent_folder_path(report_date, "Jane Agent")
        client.folders.update(
            {
                "/Imagen Allocation",
                "/Imagen Allocation/2026",
                "/Imagen Allocation/2026/December",
                "/Imagen Allocation/2026/December/05",
                legacy,
            }
        )
        client.files[legacy] = ["already-there-67890-BV.pdf"]
        created = dus.ensure_agent_day_folders(
            client, report_date, "Jane Agent", channel="imagen_day_shift"
        )
        self.assertEqual(created, [])
        self.assertNotIn(
            "/Imagen Allocation/2026/December/05/Jane Agent-D",
            client.folders,
        )
        self.assertEqual(client.files[legacy], ["already-there-67890-BV.pdf"])
        self.assertEqual(client.delete_calls, [])

    def test_night_shift_still_creates_n_when_unsuffixed_day_folder_exists(self):
        client = FakeDropbox()
        report_date = date(2026, 12, 5)
        legacy = dus.unsuffixed_agent_folder_path(report_date, "Jane Agent")
        client.folders.update(
            {
                "/Imagen Allocation",
                "/Imagen Allocation/2026",
                "/Imagen Allocation/2026/December",
                "/Imagen Allocation/2026/December/05",
                legacy,
            }
        )
        created = dus.ensure_agent_day_folders(
            client, report_date, "Jane Agent", channel="imagen_night_shift"
        )
        self.assertIn(
            "/Imagen Allocation/2026/December/05/Jane Agent-N",
            created,
        )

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

    def test_extracts_all_agents_from_consolidation_frame(self):
        rows = dus.extract_expected_rows_from_frame(_alloc_df())
        self.assertEqual(
            [(item["agent_name"], item["patient_id"]) for item in rows],
            [
                ("Jane Agent", "67890"),
                ("Jane Agent", "00123"),
                ("Other Agent", "999"),
            ],
        )

    def test_reads_consolidation_workbook_bytes(self):
        buffer = io.BytesIO()
        pd.DataFrame(
            [
                {
                    "Agent Name": "Jane Agent",
                    "Patient Name": "Pat",
                    "(PMS) Patient ID": "67890",
                    "Remark": "Workable",
                },
                {
                    "Agent Name": "Ada",
                    "Patient Name": "Ann",
                    "(PMS) Patient ID": "00123",
                    "Remark": "NTC",
                },
            ]
        ).to_excel(buffer, index=False)
        buffer.seek(0)
        rows = dus.extract_expected_rows_from_excel(buffer)
        self.assertEqual(
            [
                (item["agent_name"], item["patient_id"], item["remark"])
                for item in rows
            ],
            [
                ("Jane Agent", "67890", "Workable"),
                ("Ada", "00123", "NTC"),
            ],
        )

    def test_picks_remark_1_when_remark_header_is_missing(self):
        df = pd.DataFrame(
            [
                {
                    "Agent Name": "Jane Agent",
                    "Patient Name": "Pat",
                    "(PMS) Patient ID": "67890",
                    "Remark 1": "Verify",
                }
            ]
        )
        rows = dus.extract_expected_rows_from_frame(df)
        self.assertEqual(rows[0]["remark"], "Verify")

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

    def test_folder_name_matches_existing_and_suffixed_labels(self):
        self.assertTrue(dus.folder_matches_agent("Jane Agent", "Jane Agent"))
        self.assertTrue(dus.folder_matches_agent("Jane Agent-D", "Jane Agent"))
        self.assertTrue(dus.folder_matches_agent("jane agent-n", "Jane Agent"))
        self.assertTrue(dus.folder_matches_agent("Jane Agent (1)", "Jane Agent"))
        self.assertFalse(dus.folder_matches_agent("Other Agent", "Jane Agent"))

    def test_lists_files_from_second_dropbox_client(self):
        team = FakeDropbox()
        home = FakeDropbox()
        report_date = date(2026, 12, 5)
        legacy = dus.unsuffixed_agent_folder_path(report_date, "Jane Agent")
        home.folders.add(legacy)
        home.files[legacy] = ["Pat-Aetna-67890-BV.pdf"]
        saved = [
            {
                "agent_name": "Jane Agent",
                "patient_name": "Pat",
                "patient_id": "67890",
                "channel": "imagen_day_shift",
            }
        ]
        files = dus.list_agent_pdf_names(
            team, report_date, saved, extra_clients=[home]
        )
        rows = dus.build_report_rows(saved, files)
        self.assertEqual(rows[0]["pdf_present"], "YES")

    def test_upload_status_also_reads_legacy_unsuffixed_folder(self):
        client = FakeDropbox()
        report_date = date(2026, 12, 5)
        suffixed = dus.agent_folder_path(
            report_date, "Jane Agent", "imagen_day_shift"
        )
        legacy = dus.unsuffixed_agent_folder_path(report_date, "Jane Agent")
        client.folders.add(suffixed)
        client.files[suffixed] = []
        client.folders.add(legacy)
        client.files[legacy] = ["Pat-Aetna-67890-BV.pdf"]
        saved = [
            {
                "agent_name": "Jane Agent",
                "patient_name": "Pat",
                "patient_id": "67890",
                "channel": "imagen_day_shift",
            }
        ]
        files = dus.list_agent_pdf_names(client, report_date, saved)
        rows = dus.build_report_rows(saved, files)
        self.assertEqual(rows[0]["pdf_present"], "YES")
        self.assertEqual(rows[0]["agent_name"], "Jane Agent")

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

    def test_patient_name_from_filename(self):
        self.assertEqual(
            dus.patient_name_from_filename(
                "Joslin, Cendy-Paramount DentalHRI-67890-BV.pdf"
            ),
            "Joslin, Cendy",
        )
        self.assertEqual(
            dus.patient_name_from_filename("Jane Doe-Aetna-12345-EV.pdf"),
            "Jane Doe",
        )

    def test_dropbox_pdfs_are_rows_without_emailed_list(self):
        files_by_agent = {
            ("Afrin Hasware", "imagen_day_shift"): [
                "Joslin, Cendy-Paramount DentalHRI-67890-BV.pdf",
                "skip-me.pdf",
            ]
        }
        rows = dus.build_report_rows([], files_by_agent)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["agent_name"], "Afrin Hasware")
        self.assertEqual(rows[0]["patient_name"], "Joslin, Cendy")
        self.assertEqual(rows[0]["patient_id"], "67890")
        self.assertEqual(rows[0]["pdf_present"], "YES")

    def test_lists_dropbox_folders_when_saved_rows_are_empty(self):
        client = FakeDropbox()
        report_date = date(2026, 12, 10)
        folder = dus.unsuffixed_agent_folder_path(report_date, "Afrin Hasware")
        client.folders.add(folder)
        client.files[folder] = ["Jane Doe-Aetna-12345-EV.pdf"]
        files = dus.list_agent_pdf_names(client, report_date, [])
        rows = dus.build_report_rows([], files)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["agent_name"], "Afrin Hasware")
        self.assertEqual(rows[0]["patient_id"], "12345")
        self.assertEqual(rows[0]["pdf_present"], "YES")

    def test_dropbox_pdf_not_on_saved_list_is_still_included(self):
        saved = [
            {
                "agent_name": "Jane Agent",
                "patient_name": "Pat",
                "patient_id": "111",
                "channel": "imagen_day_shift",
            }
        ]
        files_by_agent = {
            ("Jane Agent", "imagen_day_shift"): [
                "Pat-Aetna-111-BV.pdf",
                "Other-Aetna-999-EV.pdf",
            ]
        }
        rows = dus.build_report_rows(saved, files_by_agent)
        by_id = {row["patient_id"]: row["pdf_present"] for row in rows}
        self.assertEqual(by_id, {"111": "YES", "999": "YES"})

    def test_consolidation_file_scores_yes_no_without_extra_dropbox_rows(self):
        saved = [
            {
                "agent_name": "Jane Agent",
                "patient_name": "Pat",
                "patient_id": "111",
            },
            {
                "agent_name": "Jane Agent",
                "patient_name": "Missing",
                "patient_id": "222",
            },
        ]
        files_by_agent = {
            ("Jane Agent", "imagen_night_shift"): [
                "Pat-Aetna-111-EV.pdf",
                "Extra-Aetna-999-EV.pdf",
            ]
        }
        rows = dus.build_report_rows(
            saved, files_by_agent, include_extra_dropbox=False
        )
        by_id = {row["patient_id"]: row["pdf_present"] for row in rows}
        self.assertEqual(by_id, {"111": "YES", "222": "NO"})

    def test_report_keeps_consolidation_remark(self):
        saved = [
            {
                "agent_name": "Jane Agent",
                "patient_name": "Pat",
                "patient_id": "111",
                "remark": "Workable",
            }
        ]
        files_by_agent = {
            ("Jane Agent", "imagen_day_shift"): ["Pat-Aetna-111-BV.pdf"]
        }
        rows = dus.build_report_rows(
            saved, files_by_agent, include_extra_dropbox=False
        )
        self.assertEqual(rows[0]["remark"], "Workable")
        self.assertEqual(rows[0]["pdf_present"], "YES")
        payload = dus.build_report_workbook_bytes(rows)
        sheet = load_workbook(io.BytesIO(payload))["Upload Status"]
        self.assertEqual(sheet.cell(2, 5).value, "Workable")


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
            headers,
            ["Agent Name", "Patient Name", "Patient ID", "PDF Present", "Remark"],
        )
        self.assertEqual(sheet.cell(2, 1).value, "Ada")
        self.assertEqual(sheet.cell(2, 4).value, "YES")
        self.assertFalse(sheet.cell(2, 5).value)
        self.assertEqual(sheet.cell(3, 1).value, "Bea")
        self.assertEqual(sheet.cell(3, 3).value, "00123")
        self.assertEqual(sheet.cell(3, 3).number_format, "@")
        self.assertEqual(sheet.cell(3, 4).value, "NO")
        self.assertFalse(sheet.cell(3, 5).value)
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
