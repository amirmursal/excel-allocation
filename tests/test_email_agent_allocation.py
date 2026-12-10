import unittest

from app import (
    EMAIL_AGENT_ALLOCATION_CHANNELS,
    _outbound_upload_models,
    build_email_agent_allocation_message,
    normalize_email_agent_allocation_channel,
    outbound_process_label,
)


class TestEmailAgentAllocationChannel(unittest.TestCase):
    def test_general_channel_is_valid(self):
        self.assertEqual(
            "general", normalize_email_agent_allocation_channel("general")
        )
        self.assertIn("general", EMAIL_AGENT_ALLOCATION_CHANNELS)

    def test_general_has_no_outbound_upload_model(self):
        models = _outbound_upload_models()
        self.assertNotIn("email_agent_general", models)
        self.assertEqual(
            "General allocation", outbound_process_label("email_agent_general")
        )

    def test_current_email_format(self):
        subject, html_content, filename = build_email_agent_allocation_message(
            "Ada",
            3,
            "imagen_day_shift",
            today_date="10/21/2026",
        )
        self.assertEqual(subject, "Your Work Allocation - Ada - 10/21/2026")
        self.assertIn("Your Work Allocation - Ada", html_content)
        self.assertIn("Dear Ada", html_content)
        self.assertIn("Your work allocation has been prepared and is attached to this email.", html_content)
        self.assertIn("<strong>Total Rows:</strong> 3", html_content)
        self.assertIn("Please review the attached Excel file for detailed allocation information.", html_content)
        self.assertIn("Best regards,<br>Allocation System", html_content)
        self.assertTrue(filename.startswith("Ada_allocation_"))
        self.assertTrue(filename.endswith(".xlsx"))

    def test_general_uses_custom_subject(self):
        subject, html_content, _filename = build_email_agent_allocation_message(
            "Ada",
            3,
            "general",
            today_date="10/21/2026",
            custom_subject="  Night leftover cases  ",
        )
        self.assertEqual(subject, "Night leftover cases")
        self.assertEqual(html_content, "<html><body></body></html>")
        self.assertNotIn("Dear Ada", html_content)
        self.assertNotIn("Your work allocation has been prepared", html_content)

    def test_general_requires_subject(self):
        with self.assertRaisesRegex(ValueError, "Email subject is required"):
            build_email_agent_allocation_message("Ada", 3, "general")


if __name__ == "__main__":
    unittest.main()
