"""Failure, cancellation and platform semantics of the unified test runner."""
from contextlib import redirect_stderr, redirect_stdout
import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / 'runtest.py'
spec = importlib.util.spec_from_file_location('unified_runner', SCRIPT)
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class RunnerTests(unittest.TestCase):
    def test_dry_run_all_needs_no_dependencies_or_output_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'not-created'
            with patch.object(runner, 'preflight', side_effect=AssertionError('must not execute')):
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(runner.main(['all', '--dry-run', '--output', str(output)]), 0)
            self.assertFalse(output.exists())

    def test_all_cannot_silently_skip_linux_only_tests(self):
        args = runner.parser().parse_args(['all'])
        with patch.object(runner.sys, 'platform', 'darwin'):
            with self.assertRaisesRegex(ValueError, 'require Linux'):
                runner.preflight(runner.expand_suites(args.suites, args.client), args)

    def test_existing_results_are_not_overwritten(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            summary = output / 'summary.json'
            summary.write_text('previous result')
            with patch.object(runner, 'preflight'), redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    runner.main(['infra', '--output', str(output)])
            self.assertEqual(raised.exception.code, 1)
            self.assertEqual(summary.read_text(), 'previous result')

    def test_failed_suite_does_not_hide_failures_or_prevent_other_suites(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            instance = runner.Runner(runner.parser().parse_args(['infra', 'web']), output)
            with patch.object(instance, 'run_suite', side_effect=[RuntimeError('build failed'), None]) as execute:
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(instance.run(['infra', 'web']), 1)
            self.assertEqual(execute.call_count, 2)
            report = json.loads((output / 'summary.json').read_text())
            self.assertTrue(report['complete'])
            self.assertFalse(report['passed'])
            self.assertEqual([row['status'] for row in report['suites']], ['FAIL', 'PASS'])
            self.assertEqual(report['suites'][0]['error'], 'build failed')

    def test_interrupt_preserves_partial_report_and_stops_scheduling(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            instance = runner.Runner(runner.parser().parse_args(['infra', 'web']), output)
            with patch.object(instance, 'run_suite', side_effect=KeyboardInterrupt()) as execute:
                with redirect_stdout(io.StringIO()):
                    self.assertEqual(instance.run(['infra', 'web']), 1)
            self.assertEqual(execute.call_count, 1)
            report = json.loads((output / 'summary.json').read_text())
            self.assertFalse(report['complete'])
            self.assertFalse(report['passed'])
            self.assertEqual(report['suites'][0]['error'], 'interrupted')

    def test_child_nonzero_exit_is_preserved_in_result_and_log(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            instance = runner.Runner(runner.parser().parse_args(['infra']), output)
            def fail(suite):
                instance.command([sys.executable, '-c', 'print("failure evidence"); raise SystemExit(7)'])
            with patch.object(instance, 'run_suite', side_effect=fail), redirect_stdout(io.StringIO()):
                self.assertEqual(instance.run(['infra']), 1)
            report = json.loads((output / 'summary.json').read_text())
            self.assertIn('exited 7', report['suites'][0]['error'])
            self.assertIn('failure evidence', (output / 'infra.log').read_text())


if __name__ == '__main__':
    unittest.main()
