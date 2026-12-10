import unittest
import uuid

import pandas as pd
from sqlalchemy import inspect as sa_inspect

from app import DayShiftFile, User, _list_uploaded_files, app, db


class TestFileListDoesNotBreakReads(unittest.TestCase):
    def test_deferred_list_still_exposes_excel_for_consolidation(self):
        """Homepage lists skip file_data, but get_file_data and consolidate still work."""
        token = uuid.uuid4().hex[:8]
        email = f"defer-safety-{token}@example.com"
        filename = f"defer-safety-{token}.xlsx"

        with app.app_context():
            user = User(email=email, name="Defer Safety", role="agent")
            user.set_password("x")
            db.session.add(user)
            db.session.commit()
            rec = None
            try:
                rec = DayShiftFile(agent_id=user.id, filename=filename)
                rec.set_file_data(
                    pd.DataFrame(
                        [
                            {
                                "Agent Name": "Safety Agent",
                                "Remark": "",
                                "Patient ID": token,
                            }
                        ]
                    )
                )
                db.session.add(rec)
                db.session.commit()

                listed = _list_uploaded_files(DayShiftFile, user.id)
                self.assertTrue(listed)
                listed_row = next(f for f in listed if f.filename == filename)
                self.assertIn("file_data", sa_inspect(listed_row).unloaded)
                self.assertEqual("Defer Safety", listed_row.agent.name)

                loaded = listed_row.get_file_data()
                self.assertIsNotNone(loaded)
                loaded_df = loaded if isinstance(loaded, pd.DataFrame) else None
                if loaded_df is None and isinstance(loaded, dict):
                    loaded_df = next(iter(loaded.values()))
                self.assertIsInstance(loaded_df, pd.DataFrame)
                self.assertEqual("Safety Agent", loaded_df.iloc[0]["Agent Name"])
                self.assertEqual(token, str(loaded_df.iloc[0]["Patient ID"]))
            finally:
                if rec is not None and rec.id:
                    DayShiftFile.query.filter_by(id=rec.id).delete()
                User.query.filter_by(email=email).delete()
                db.session.commit()
