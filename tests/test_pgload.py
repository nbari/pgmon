"""Test pgload diagnostics and signal handling without a database."""

import contextlib
import io
import signal
import unittest
from unittest.mock import patch

import pgload


class PgloadTest(unittest.TestCase):
    def test_startup_omits_the_dsn(self):
        output = io.StringIO()
        dsn = "postgresql://test-host.example.test/demo"
        with patch.object(pgload, "DSN", dsn), contextlib.redirect_stderr(output):
            pgload.print_startup()

        self.assertIn("active workers", output.getvalue())
        self.assertNotIn(dsn, output.getvalue())

    def test_signal_handler_only_requests_shutdown(self):
        with (
            patch.object(pgload, "log_lines") as log,
            patch.object(pgload, "stop_event") as event,
            patch.object(pgload, "stop_requested", False),
        ):
            pgload.handle_signal(signal.SIGTERM, None)
            self.assertTrue(pgload.stop_requested)
            log.assert_not_called()
            event.set.assert_not_called()
