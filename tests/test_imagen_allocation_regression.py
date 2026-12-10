import unittest

import pandas as pd

from app import (
    _count_rows_assigned_to_agent,
    _detect_insurance_carrier_column,
    _fill_below_capacity_agents_from_matching_leftovers,
    _fill_named_agent_from_matching_leftovers,
    _keep_primary_secondary_patient_pairs_together,
    _strip_invalid_oon_assignments,
    _sync_agent_allocated_counts_from_df,
    can_agent_work_with_insurance,
    enforce_first_priority_assignment_on_df,
    process_allocation_files_with_dates,
)


class TestImagenAllocationRegression(unittest.TestCase):
    def test_insurance_column_prefers_pms_payer(self):
        both = pd.DataFrame(
            columns=["Dental Primary Ins Carr", "(PMS) Payer", "Insurance"]
        )
        self.assertEqual("(PMS) Payer", _detect_insurance_carrier_column(both))
        spaced = pd.DataFrame(columns=["  (pms) payer  "])
        self.assertEqual("  (pms) payer  ", _detect_insurance_carrier_column(spaced))
        legacy = pd.DataFrame(columns=["Dental Primary Ins Carr"])
        self.assertEqual(
            "Dental Primary Ins Carr", _detect_insurance_carrier_column(legacy)
        )

    def test_primary_secondary_same_patient_moves_to_primary_agent(self):
        df = pd.DataFrame(
            [
                {
                    "(PMS) Patient ID": 111,
                    "Insurance Type": "PRIMARY",
                    "Agent Name": "Agent One",
                    "Supervisor": "Sam",
                },
                {
                    "(PMS) Patient ID": "111.0",
                    "Insurance Type": "secondary",
                    "Agent Name": "Agent Two",
                    "Supervisor": "Pat",
                },
                {
                    "(PMS) Patient ID": 222,
                    "Insurance Type": "PRIMARY",
                    "Agent Name": "Agent Two",
                    "Supervisor": "Pat",
                },
            ]
        )
        agents = [
            {"name": "Agent One", "supervisor": "Sam", "row_indices": [0], "allocated": 1},
            {"name": "Agent Two", "supervisor": "Pat", "row_indices": [1, 2], "allocated": 2},
        ]
        moved = _keep_primary_secondary_patient_pairs_together(df, agents)
        self.assertGreaterEqual(moved, 1)
        self.assertEqual("Agent One", str(df.at[0, "Agent Name"]).strip())
        self.assertEqual("Agent One", str(df.at[1, "Agent Name"]).strip())
        self.assertEqual("Agent Two", str(df.at[2, "Agent Name"]).strip())
        self.assertEqual(2, agents[0]["allocated"])
        self.assertEqual(1, agents[1]["allocated"])

    def test_primary_secondary_unassigned_pair_stays_blank(self):
        df = pd.DataFrame(
            [
                {
                    "(PMS) Patient ID": "P9",
                    "Insurance Type": "PRIMARY",
                    "Agent Name": "",
                },
                {
                    "(PMS) Patient ID": "P9",
                    "Insurance Type": "SECONDARY",
                    "Agent Name": "",
                },
            ]
        )
        _keep_primary_secondary_patient_pairs_together(df, [])
        self.assertEqual("", str(df.at[0, "Agent Name"]).strip())
        self.assertEqual("", str(df.at[1, "Agent Name"]).strip())

    def test_process_keeps_primary_secondary_same_patient_on_one_agent(self):
        allocation_df = {
            "main": pd.DataFrame(
                [
                    {
                        "Agent Name": "Agent One",
                        "CC": 1,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "First",
                        "Category": "Junior",
                    },
                    {
                        "Agent Name": "Agent Two",
                        "CC": 1,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "First",
                        "Category": "Junior",
                    },
                ]
            )
        }
        data_df = pd.DataFrame(
            [
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Patient ID": "555",
                    "Insurance Type": "PRIMARY",
                    "(PMS) Payer": "Aetna",
                    "Remark": "",
                    "RowKey": 1,
                },
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Patient ID": "555",
                    "Insurance Type": "SECONDARY",
                    "(PMS) Payer": "Aetna",
                    "Remark": "",
                    "RowKey": 2,
                },
            ]
        )
        result_message, processed_df = process_allocation_files_with_dates(
            allocation_df=allocation_df,
            data_df=data_df,
            selected_dates=[],
            custom_dates="",
            appointment_dates=["2026-07-01"],
            appointment_dates_second=[],
            receive_dates=[],
            selected_shift=None,
            excluded_agents=[],
        )
        self.assertIsNotNone(processed_df, msg=result_message)
        names = (
            processed_df["Agent Name"].fillna("").astype(str).str.strip().tolist()
        )
        self.assertTrue(all(names), msg=f"Both rows should be assigned:\n{processed_df}")
        self.assertEqual(names[0], names[1], msg=f"Split across agents:\n{processed_df}")

    def test_sticky_assignment_retries_rows_for_other_eligible_agents(self):
        """
        Regression guard:
        With >20 rows on the same appointment date, first agent hits per-date cap.
        Remaining rows must still be retried on next eligible agent.
        """
        allocation_df = {
            "main": pd.DataFrame(
                [
                    {
                        "Agent Name": "Agent One",
                        "CC": 30,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "Second",
                        "Category": "Junior",
                    },
                    {
                        "Agent Name": "Agent Two",
                        "CC": 30,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "Second",
                        "Category": "Junior",
                    },
                ]
            )
        }

        # 21 rows same appointment date and carrier; all become Second Priority.
        rows = []
        for i in range(21):
            rows.append(
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Payer": "Aetna",
                    "Remark": "",
                    "RowKey": i + 1,
                }
            )
        data_df = pd.DataFrame(rows)

        result_message, processed_df = process_allocation_files_with_dates(
            allocation_df=allocation_df,
            data_df=data_df,
            selected_dates=[],
            custom_dates="",
            appointment_dates=[],
            appointment_dates_second=["2026-07-01"],
            receive_dates=[],
            selected_shift=None,
            excluded_agents=[],
        )

        self.assertIsNotNone(processed_df, msg=result_message)
        self.assertIn("Agent Name", processed_df.columns)

        allocated_count = (
            processed_df["Agent Name"].fillna("").astype(str).str.strip().ne("").sum()
        )
        self.assertEqual(
            21,
            allocated_count,
            msg=f"Expected all rows allocated across eligible agents. Result: {result_message}",
        )

        by_agent = (
            processed_df["Agent Name"].fillna("").astype(str).str.strip().value_counts()
        )
        self.assertGreaterEqual(by_agent.get("Agent One", 0), 20)
        self.assertGreaterEqual(by_agent.get("Agent Two", 0), 1)

    def test_ui_allocated_count_matches_dataframe_names(self):
        """UI allocated must come from Agent Name values, not a stale counter."""
        df = pd.DataFrame(
            {
                "Agent Name": ["Aisha Khan", "aisha khan ", "", "Rina Shah"],
            }
        )
        agents = [
            {"name": "Aisha Khan", "allocated": 0, "row_indices": []},
            {"name": "Rina Shah", "allocated": 0, "row_indices": []},
            {"name": "Zero Agent", "allocated": 0, "row_indices": []},
        ]

        self.assertEqual(_count_rows_assigned_to_agent(df, "Aisha Khan"), 2)
        _sync_agent_allocated_counts_from_df(df, agents)

        self.assertEqual(agents[0]["allocated"], 2)
        self.assertEqual(agents[1]["allocated"], 1)
        self.assertEqual(agents[2]["allocated"], 0)

    def test_process_summary_allocated_matches_output_file(self):
        """After processing, each agent's UI count must match the output file."""
        import app as app_module

        allocation_df = {
            "main": pd.DataFrame(
                [
                    {
                        "Agent Name": "Agent One",
                        "CC": 10,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "Second",
                        "Category": "Junior",
                    },
                    {
                        "Agent Name": "Agent Two",
                        "CC": 10,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "Second",
                        "Category": "Junior",
                    },
                ]
            )
        }
        data_df = pd.DataFrame(
            [
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Payer": "Aetna",
                    "Remark": "Workable",
                    "RowKey": i + 1,
                }
                for i in range(8)
            ]
        )

        result_message, processed_df = process_allocation_files_with_dates(
            allocation_df=allocation_df,
            data_df=data_df,
            selected_dates=[],
            custom_dates="",
            appointment_dates=[],
            appointment_dates_second=["2026-07-01"],
            receive_dates=[],
            selected_shift=None,
            excluded_agents=[],
        )

        self.assertIsNotNone(processed_df, msg=result_message)
        self.assertTrue(app_module.agent_allocations_data)

        file_counts = (
            processed_df["Agent Name"]
            .fillna("")
            .astype(str)
            .str.strip()
            .str.lower()
            .value_counts()
        )
        for agent in app_module.agent_allocations_data:
            name = str(agent.get("name") or "").strip()
            expected = int(file_counts.get(name.lower(), 0))
            allocated = int(agent.get("allocated", 0) or 0)
            self.assertEqual(
                allocated,
                expected,
                msg=f"{name}: UI allocated={allocated} file={expected}",
            )
            self.assertIn(
                f">{allocated}<span",
                result_message,
                msg=f"UI HTML is missing allocated count for {name}",
            )

    def test_junior_does_not_receive_unlisted_insurance(self):
        """Junior agents must not be assigned insurance outside their list."""
        junior = {
            "name": "Junior Agent",
            "capacity": 40,
            "allocated": 0,
            "row_indices": [],
            "is_senior": False,
            "priority_status": "First",
            "insurance_companies": ["Aetna"],
        }
        senior = {
            "name": "Senior Agent",
            "capacity": 40,
            "allocated": 0,
            "row_indices": [],
            "is_senior": True,
            "priority_status": "First",
            "insurance_companies": ["ALL_COMPANIES"],
        }

        self.assertTrue(can_agent_work_with_insurance(junior, "Aetna"))
        self.assertFalse(can_agent_work_with_insurance(junior, "BCBS Texas"))
        self.assertTrue(can_agent_work_with_insurance(senior, "BCBS Texas"))

        df = pd.DataFrame(
            [
                {
                    "Agent Name": "",
                    "Priority Status": "First Priority",
                    "(PMS) Payer": "BCBS Texas",
                },
                {
                    "Agent Name": "",
                    "Priority Status": "First Priority",
                    "(PMS) Payer": "Aetna",
                },
            ]
        )
        enforce_first_priority_assignment_on_df(df, [junior, senior])

        bcbs_agent = str(df.at[0, "Agent Name"]).strip()
        aetna_agent = str(df.at[1, "Agent Name"]).strip()
        self.assertEqual(bcbs_agent, "Senior Agent")
        self.assertIn(aetna_agent, {"Junior Agent", "Senior Agent"})
        self.assertNotEqual(bcbs_agent, "Junior Agent")

    def test_process_does_not_give_junior_foreign_insurance(self):
        allocation_df = {
            "main": pd.DataFrame(
                [
                    {
                        "Agent Name": "Affan Kalal",
                        "CC": 20,
                        "Insurance List": "Guardian, Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "First",
                        "Category": "Junior",
                    }
                ]
            )
        }
        data_df = pd.DataFrame(
            [
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Payer": "BCBS Texas",
                    "Remark": "Workable",
                    "Priority Status": "First Priority",
                    "RowKey": 1,
                },
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Payer": "Aetna",
                    "Remark": "Workable",
                    "Priority Status": "First Priority",
                    "RowKey": 2,
                },
            ]
        )

        result_message, processed_df = process_allocation_files_with_dates(
            allocation_df=allocation_df,
            data_df=data_df,
            selected_dates=[],
            custom_dates="",
            appointment_dates=["2026-07-01"],
            appointment_dates_second=[],
            receive_dates=[],
            selected_shift=None,
            excluded_agents=[],
        )

        self.assertIsNotNone(processed_df, msg=result_message)
        assigned = processed_df[
            processed_df["Agent Name"].fillna("").astype(str).str.strip().ne("")
        ]
        self.assertTrue(
            (assigned["(PMS) Payer"] == "Aetna").all(),
            msg=f"Junior received non-listed insurance:\n{assigned}",
        )
        bcbs_rows = processed_df[
            processed_df["(PMS) Payer"] == "BCBS Texas"
        ]
        self.assertTrue(
            bcbs_rows["Agent Name"].fillna("").astype(str).str.strip().eq("").all(),
            msg="BCBS Texas must stay unassigned when no capable agent exists",
        )

    def test_first_priority_only_goes_to_first_agents(self):
        """First Priority rows must not be assigned to Second/Third agents."""
        from app import can_agent_work_with_priority

        first_agent = {
            "name": "First Agent",
            "capacity": 20,
            "allocated": 0,
            "row_indices": [],
            "is_senior": False,
            "priority_status": "First",
            "insurance_companies": ["Aetna"],
        }
        second_agent = {
            "name": "Second Agent",
            "capacity": 20,
            "allocated": 0,
            "row_indices": [],
            "is_senior": False,
            "priority_status": "Second",
            "insurance_companies": ["Aetna"],
        }

        self.assertTrue(can_agent_work_with_priority(first_agent, "First Priority"))
        self.assertFalse(can_agent_work_with_priority(second_agent, "First Priority"))
        self.assertFalse(can_agent_work_with_priority(second_agent, "1st Priority"))

        allocation_df = {
            "main": pd.DataFrame(
                [
                    {
                        "Agent Name": "Second Agent",
                        "CC": 20,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "Second",
                        "Category": "Junior",
                    },
                    {
                        "Agent Name": "First Agent",
                        "CC": 20,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "First",
                        "Category": "Junior",
                    },
                ]
            )
        }
        data_df = pd.DataFrame(
            [
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Payer": "Aetna",
                    "Remark": "Workable",
                    "RowKey": i + 1,
                }
                for i in range(4)
            ]
        )

        result_message, processed_df = process_allocation_files_with_dates(
            allocation_df=allocation_df,
            data_df=data_df,
            selected_dates=[],
            custom_dates="",
            appointment_dates=["2026-07-01"],
            appointment_dates_second=[],
            receive_dates=[],
            selected_shift=None,
            excluded_agents=[],
        )

        self.assertIsNotNone(processed_df, msg=result_message)
        assigned_names = (
            processed_df["Agent Name"].fillna("").astype(str).str.strip().tolist()
        )
        self.assertNotIn(
            "Second Agent",
            assigned_names,
            msg="Second-priority agent received First Priority rows",
        )
        self.assertTrue(
            all(name in ("", "First Agent") for name in assigned_names),
            msg=f"Unexpected assignees: {assigned_names}",
        )

    def test_below_capacity_agent_gets_matching_unassigned_rows(self):
        """Agents with leftover capacity must take remaining matching rows."""
        allocation_df = {
            "main": pd.DataFrame(
                [
                    {
                        "Agent Name": "Capacity Agent",
                        "CC": 12,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "Second",
                        "Category": "Junior",
                    }
                ]
            )
        }
        data_df = pd.DataFrame(
            [
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Payer": "Aetna",
                    "Remark": "Workable",
                    "RowKey": i + 1,
                }
                for i in range(8)
            ]
        )

        result_message, processed_df = process_allocation_files_with_dates(
            allocation_df=allocation_df,
            data_df=data_df,
            selected_dates=[],
            custom_dates="",
            appointment_dates=[],
            appointment_dates_second=["2026-07-01"],
            receive_dates=[],
            selected_shift=None,
            excluded_agents=[],
        )

        self.assertIsNotNone(processed_df, msg=result_message)
        assigned = (
            processed_df["Agent Name"].fillna("").astype(str).str.strip().ne("").sum()
        )
        self.assertEqual(
            8,
            assigned,
            msg=f"Expected all matching rows allocated. Result: {result_message}",
        )
        self.assertTrue(
            (
                processed_df["Agent Name"].fillna("").astype(str).str.strip()
                == "Capacity Agent"
            ).all()
        )

    def test_alisha_leftover_requires_insurance_and_priority_match(self):
        """Alisha (Second) takes leftover DD INS/DD California Second rows, not First."""
        alisha = {
            "name": "Alisha Palker",
            "capacity": 45,
            "allocated": 44,
            "row_indices": [],
            "is_senior": False,
            "priority_status": "Second",
            "insurance_companies": [
                "DD California",
                "DD Florida",
                "DD Texas",
                "DD Michigan",
            ],
        }
        self.assertTrue(can_agent_work_with_insurance(alisha, "DD INS"))
        self.assertTrue(can_agent_work_with_insurance(alisha, "DD California"))
        self.assertTrue(can_agent_work_with_insurance(alisha, "DD Toolkit"))

        df = pd.DataFrame(
            [
                {
                    "Agent Name": "",
                    "Priority Status": "First Priority",
                    "(PMS) Payer": "DD California",
                },
                {
                    "Agent Name": "",
                    "Priority Status": "Second Priority",
                    "(PMS) Payer": "DD INS",
                },
                {
                    "Agent Name": "",
                    "Priority Status": "Second Priority",
                    "(PMS) Payer": "Aetna",
                },
            ]
        )
        filled = _fill_named_agent_from_matching_leftovers(
            df, [alisha], "Alisha Palker"
        )
        self.assertEqual(1, filled)
        self.assertEqual("", str(df.at[0, "Agent Name"]).strip())
        self.assertEqual("Alisha Palker", str(df.at[1, "Agent Name"]).strip())
        self.assertEqual("", str(df.at[2, "Agent Name"]).strip())

    def test_ayan_leftover_requires_insurance_and_priority_match(self):
        """Ayan (Second) takes leftover Aetna/Metlife/Cigna Second/Third rows, not First."""
        ayan = {
            "name": "Ayan Shaikh",
            "capacity": 20,
            "allocated": 0,
            "row_indices": [],
            "is_senior": False,
            "priority_status": "Second",
            "insurance_companies": ["Aetna", "Metlife", "Cigna"],
        }
        self.assertTrue(can_agent_work_with_insurance(ayan, "Aetna Dental"))
        self.assertTrue(can_agent_work_with_insurance(ayan, "MET LIFE"))
        self.assertTrue(can_agent_work_with_insurance(ayan, "Cigna"))
        self.assertFalse(can_agent_work_with_insurance(ayan, "DD California"))

        df = pd.DataFrame(
            [
                {
                    "Agent Name": "",
                    "Priority Status": "First Priority",
                    "(PMS) Payer": "Aetna",
                },
                {
                    "Agent Name": "",
                    "Priority Status": "Second Priority",
                    "(PMS) Payer": "Aetna Dental",
                },
                {
                    "Agent Name": "",
                    "Priority Status": "Third Priority",
                    "(PMS) Payer": "Cigna",
                },
                {
                    "Agent Name": "",
                    "Priority Status": "Second Priority",
                    "(PMS) Payer": "Guardian",
                },
            ]
        )
        filled = _fill_named_agent_from_matching_leftovers(
            df, [ayan], "Ayan Shaikh"
        )
        self.assertEqual(2, filled)
        self.assertEqual("", str(df.at[0, "Agent Name"]).strip())
        self.assertEqual("Ayan Shaikh", str(df.at[1, "Agent Name"]).strip())
        self.assertEqual("Ayan Shaikh", str(df.at[2, "Agent Name"]).strip())
        self.assertEqual("", str(df.at[3, "Agent Name"]).strip())

    def test_ayan_leftover_ignores_single_secondary_lock(self):
        """Single leftover rows with secondary insurance still go to Ayan if ins+priority match."""
        ayan = {
            "name": "Ayan Shaikh",
            "capacity": 20,
            "allocated": 0,
            "row_indices": [],
            "is_senior": False,
            "priority_status": "Second",
            "has_single_preference": True,
            "allocation_preference_raw": "Single",
            "insurance_companies": ["Aetna", "Metlife", "Cigna"],
        }
        df = pd.DataFrame(
            [
                {
                    "Agent Name": "",
                    "Priority Status": "Second Priority",
                    "(PMS) Payer": "Aetna",
                    "Dental Secondary Ins Carr": "Guardian",
                }
            ]
        )
        filled = _fill_named_agent_from_matching_leftovers(
            df, [ayan], "Ayan Shaikh"
        )
        self.assertEqual(1, filled)
        self.assertEqual("Ayan Shaikh", str(df.at[0, "Agent Name"]).strip())

    def test_ayan_leftover_fills_capacity_from_matching_rows(self):
        """30 leftover Aetna Second rows fill Ayan to target 20 even with NTC remarks."""
        ayan = {
            "name": "Ayan Shaikh",
            "capacity": 20,
            "allocated": 0,
            "row_indices": [],
            "is_senior": False,
            "priority_status": "Second",
            "has_single_preference": True,
            "allocation_preference_raw": "Single",
            "insurance_companies": ["Aetna", "Metlife", "Cigna"],
        }
        df = pd.DataFrame(
            [
                {
                    "Agent Name": "",
                    "Priority Status": "Second Priority",
                    "(PMS) Payer": "Aetna",
                    "Remark": "NTC",
                }
                for _ in range(30)
            ]
        )
        filled = _fill_named_agent_from_matching_leftovers(
            df, [ayan], "Ayan Shaikh"
        )
        self.assertEqual(20, filled)
        self.assertEqual(20, int(ayan.get("allocated", 0) or 0))
        self.assertEqual(20, int((df["Agent Name"] == "Ayan Shaikh").sum()))

    def test_leftover_fill_reaches_zero_allocation_juniors(self):
        """Khurshidbanu, Saqib, and Sumaiya take leftover matches, not only Alisha/Ayan."""
        agents = [
            {
                "name": name,
                "capacity": 10,
                "allocated": 0,
                "row_indices": [],
                "is_senior": False,
                "priority_status": "Second",
                "has_single_preference": True,
                "allocation_preference_raw": "Single",
                "insurance_companies": ["Aetna"],
            }
            for name in (
                "Khurshidbanu Shaikh",
                "Saqib Sutar",
                "Sumaiya Desai",
            )
        ]
        rows = []
        for _ in range(30):
            rows.append(
                {
                    "Agent Name": "",
                    "Priority Status": "Second Priority",
                    "(PMS) Payer": "Aetna",
                    "Remark": "NTC",
                }
            )
        for _ in range(10):
            rows.append(
                {
                    "Agent Name": "",
                    "Priority Status": "First Priority",
                    "(PMS) Payer": "Aetna",
                    "Remark": "NTC",
                }
            )
        df = pd.DataFrame(rows)
        filled = _fill_below_capacity_agents_from_matching_leftovers(df, agents)
        self.assertEqual(30, filled)
        for agent in agents:
            self.assertEqual(10, int(agent.get("allocated", 0) or 0))
            self.assertEqual(
                10, int((df["Agent Name"] == agent["name"]).sum())
            )

    def test_leftover_fill_does_not_give_oon_rows_to_non_oon_agents(self):
        """OON leftover rows must stay off non-OON agents even when insurance+priority match."""
        regular = {
            "name": "Regular Junior",
            "capacity": 10,
            "allocated": 0,
            "row_indices": [],
            "is_senior": False,
            "priority_status": "Second",
            "has_oon20_location_access": False,
            "insurance_companies": ["Aetna"],
        }
        oon_agent = {
            "name": "OON Junior",
            "capacity": 10,
            "allocated": 0,
            "row_indices": [],
            "is_senior": False,
            "priority_status": "Second",
            "has_oon20_location_access": True,
            "insurance_companies": ["Aetna"],
        }
        df = pd.DataFrame(
            [
                {
                    "Agent Name": "",
                    "Priority Status": "Second Priority",
                    "(PMS) Payer": "Aetna",
                    "OON20%": "YES",
                },
                {
                    "Agent Name": "",
                    "Priority Status": "Second Priority",
                    "(PMS) Payer": "Aetna",
                    "OON20%": "",
                },
            ]
        )
        df.attrs["oon20_location_col"] = "OON20%"
        filled = _fill_below_capacity_agents_from_matching_leftovers(
            df, [regular, oon_agent]
        )
        self.assertEqual(2, filled)
        self.assertEqual("OON Junior", str(df.at[0, "Agent Name"]).strip())
        self.assertEqual("Regular Junior", str(df.at[1, "Agent Name"]).strip())

    def test_strip_invalid_oon_assignments_removes_leaks(self):
        regular = {
            "name": "Regular Junior",
            "capacity": 10,
            "allocated": 1,
            "row_indices": [0],
            "has_oon20_location_access": False,
        }
        df = pd.DataFrame(
            [
                {
                    "Agent Name": "Regular Junior",
                    "OON20%": "YES",
                }
            ]
        )
        df.attrs["oon20_location_col"] = "OON20%"
        removed = _strip_invalid_oon_assignments(df, [regular])
        self.assertEqual(1, removed)
        self.assertEqual("", str(df.at[0, "Agent Name"]).strip())

    def test_imagen_pipeline_keeps_oon_rows_off_non_oon_agents(self):
        allocation_df = {
            "main": pd.DataFrame(
                [
                    {
                        "Agent Name": "Regular Junior",
                        "CC": 20,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "Second",
                        "Category": "Junior",
                        "OON20%": "NO",
                    },
                    {
                        "Agent Name": "OON Junior",
                        "CC": 2,
                        "Insurance List": "Aetna",
                        "Allocation Preference": "Mix",
                        "Priority Status": "Second",
                        "Category": "Junior",
                        "OON20%": "YES",
                    },
                ]
            )
        }
        rows = []
        for i in range(5):
            rows.append(
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Payer": "Aetna",
                    "Remark": "",
                    "OON20%": "YES",
                    "RowKey": i + 1,
                }
            )
        for i in range(5):
            rows.append(
                {
                    "Appointment Date": "07/01/2026",
                    "(PMS) Payer": "Aetna",
                    "Remark": "",
                    "OON20%": "",
                    "RowKey": i + 6,
                }
            )
        data_df = pd.DataFrame(rows)
        result_message, processed_df = process_allocation_files_with_dates(
            allocation_df=allocation_df,
            data_df=data_df,
            selected_dates=[],
            custom_dates="",
            appointment_dates=[],
            appointment_dates_second=["2026-07-01"],
            receive_dates=[],
            selected_shift=None,
            excluded_agents=[],
        )
        self.assertIsNotNone(processed_df, msg=result_message)
        oon_assigned = processed_df[
            processed_df["OON20%"].fillna("").astype(str).str.strip().str.upper()
            == "YES"
        ]["Agent Name"].fillna("").astype(str).str.strip()
        self.assertTrue(
            oon_assigned.isin(["", "OON Junior"]).all(),
            msg=f"OON rows leaked to non-OON agents: {oon_assigned.tolist()}",
        )
        self.assertNotIn("Regular Junior", set(oon_assigned.tolist()))


class TestImagenDownloadPersistence(unittest.TestCase):
    def test_disk_result_shows_download_after_memory_clear(self):
        import tempfile
        from unittest.mock import patch

        import app as app_module

        tmp = tempfile.TemporaryDirectory()
        dir_patch = patch.object(app_module, "_imagen_job_dir", lambda: tmp.name)
        dir_patch.start()
        try:
            app_module.data_file_data = None
            app_module.processing_result = None
            pd.DataFrame({"A": [1]}).to_excel(
                app_module._imagen_job_xlsx_path(), index=False
            )
            app_module._write_imagen_job_status(
                {
                    "status": "ready",
                    "message": "<h3>✅ Imagen Allocation Complete</h3>",
                    "download_name": "Imagen Allocation 10_04_2026.xlsx",
                }
            )
            self.assertTrue(app_module._imagen_result_file_ready())
            with app_module.app.test_client() as client:
                with client.session_transaction() as sess:
                    sess["user_id"] = "admin@example.com"
                    sess["user_role"] = "admin"
                download = client.post("/download_result")
                self.assertEqual(200, download.status_code)
        finally:
            app_module._clear_imagen_job_files()
            dir_patch.stop()
            tmp.cleanup()


if __name__ == "__main__":
    unittest.main()
