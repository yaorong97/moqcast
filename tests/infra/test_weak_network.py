"""Regression tests for measurement semantics and native runner failure paths (no tc/server)."""
import importlib.util
import contextlib
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
TEST_ROOT = HERE.parent
sys.path.insert(0, str(TEST_ROOT / 'runners'))


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


analyzer = module('analyzer', TEST_ROOT / 'support/analyze-weak.py')
runner = module('runner', TEST_ROOT / 'runners/latency-e2e-native.py')


class AnalysisTests(unittest.TestCase):
    def recovery_records(self, overrides=None):
        records = [dict(type='object', kind=kind, t_ms=t, payload_bytes=100,
                        capture_latency_ms=20)
                   for t in range(1000, 6000, 100) for kind in ('video', 'audio')]
        if overrides:
            records[0].update(overrides)
        return records + [dict(type='metrics_status', dropped_records=0)]

    def test_old_audio_cannot_hide_in_an_otherwise_healthy_recovery(self):
        summary = dict(schema_version=2, weak_end_ms=1000, run_end_ms=6000)
        records = self.recovery_records()
        self.assertEqual(analyzer.validate_run(summary, records), [])
        records[1]['capture_latency_ms'] = 11000
        errors = analyzer.validate_run(summary, records)
        self.assertTrue(any('audio recovery contains stale media' in error for error in errors), errors)

    def test_continuous_but_delayed_video_fails_after_recovery_grace(self):
        summary = dict(schema_version=2, weak_end_ms=1000, run_end_ms=6000)
        records = self.recovery_records()
        for record in records:
            if record.get('kind') == 'video' and record['t_ms'] >= 4000:
                record['capture_latency_ms'] = 700
        errors = analyzer.validate_run(summary, records)
        self.assertTrue(any('video settled recovery P95' in error for error in errors), errors)

    def test_unknown_or_invalid_latency_cannot_pass_freshness_validation(self):
        summary = dict(schema_version=2, weak_end_ms=1000, run_end_ms=6000)
        for value in (None, -1, float('nan'), float('inf')):
            errors = analyzer.validate_run(summary, self.recovery_records({'capture_latency_ms': value}))
            self.assertTrue(any('invalid latency' in error for error in errors), (value, errors))

    def test_healthy_peer_is_checked_during_the_slow_viewer_phase(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            summary = dict(schema_version=2, run_epoch_ms=0, weak_start_ms=0,
                           weak_end_ms=1000, run_end_ms=6000, recovery_s=5,
                           extra_watch_metrics=['healthy.jsonl'])
            records = self.recovery_records()
            (root / 'summary.json').write_text(json.dumps(summary))
            (root / 'metrics.jsonl').write_text(''.join(json.dumps(x) + '\n' for x in records))
            peer = [dict(type='object', kind=kind, t_ms=t, payload_bytes=100, capture_latency_ms=700)
                    for t in range(0, 1000, 100) for kind in ('video', 'audio')] + records
            (root / 'healthy.jsonl').write_text(''.join(json.dumps(x) + '\n' for x in peer))
            with contextlib.redirect_stdout(io.StringIO()):
                result = analyzer.analyze(root, check=True, json_output=root / 'analysis.json')
            self.assertEqual(result, 1)
            report = json.loads((root / 'analysis.json').read_text())
            self.assertFalse(report['passed'])
            self.assertTrue(any('healthy video weak-phase P95' in error for error in report['validation_errors']))

    def test_queue_gauge_not_cumulative_counter(self):
        self.assertEqual(analyzer.queue_depth({'total_enqueued_fanout_objects': 9000,
            'subscriber_stats': [{'pending_objects': 2}, {'pending_objects': 3}]}), 5)
        self.assertIsNone(analyzer.queue_depth({'total_enqueued_fanout_objects': 9000}))
        self.assertEqual(analyzer.queue_depth({
            'subscriber_stats': [{'queued_objects': 2}, {'queued_objects': 3}]}), 5)
        self.assertIsNone(analyzer.queue_depth({'active_subscribers': 2, 'subscriber_stats': []}))

    def test_counters_use_boundary_baseline_and_handle_reset(self):
        samples = [dict(t_ms=t, stats={'ingested_objects': n})
                   for t, n in [(0, 100), (10, 105), (20, 2), (30, 5)]]
        self.assertEqual(analyzer.counter_delta(samples, 'ingested_objects', 10, 30), 7)
        self.assertIsNone(analyzer.counter_delta(samples, 'missing', 10, 30))

    def test_silence_including_phase_edges_counts_as_gap(self):
        rows = analyzer.phase_rows([dict(t_ms=200, kind='video', payload_bytes=1000,
                                         capture_latency_ms=10)], [], [('recovery', 0, 2000)])
        self.assertEqual(rows[0]['max_gap_ms'], 1800)
        self.assertEqual(rows[0]['kbps'], 4)
        self.assertEqual(rows[1]['max_gap_ms'], 2000)
        self.assertIsNone(rows[1]['p95'])

    def test_legacy_or_lost_metrics_cannot_pass_validation(self):
        self.assertTrue(analyzer.validate_run({'schema_version': 1}, []))
        summary = dict(schema_version=2, weak_end_ms=1000, run_end_ms=2000)
        records = [dict(type='metrics_status', dropped_records=1)]
        self.assertIn('metrics writer dropped samples; run is incomplete', analyzer.validate_run(summary, records))

    def test_overrides_preserve_other_sections(self):
        text = '[session]\nmode = "keep"\n[rate_control] # comment\nmode = "shadow"\n[video]\nfps = 30\n'
        result = runner.override_config(text, 'rate_control', 'mode', 'enforced')
        self.assertIn('mode = "keep"', result)
        self.assertIn('mode = "enforced"', result)
        self.assertNotIn('shadow', result)
        self.assertIn('[transport]\nvideo_delta_mode = "stream_first"',
                      runner.override_config(result, 'transport', 'video_delta_mode', 'stream_first'))

    @unittest.skipUnless(sys.platform.startswith('linux'), 'netem execution requires Linux')
    def test_schedule_records_tc_failure_without_changing_network(self):
        with tempfile.TemporaryDirectory(prefix='moqcast-schedule-') as directory:
            root = Path(directory)
            tc = root / 'tc'
            tc.write_text('#!/bin/sh\nexit 7\n')
            tc.chmod(0o755)
            steps = root / 'steps'
            steps.write_text('0 up 20 2 0 4mbit\n')
            status = root / 'status'
            env = {**os.environ, 'PATH': str(root) + os.pathsep + os.environ['PATH']}
            result = subprocess.run(['sh', str(TEST_ROOT / 'weak-network/linux-weak-network-e2e.sh'), '__schedule',
                                     str(steps), str(root / 'timeline'), 'test-veth', 'test-peer',
                                     '200', str(status)], env=env, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(status.read_text().strip(), '7')

    @unittest.skipUnless(sys.platform.startswith('linux'), 'network namespaces require Linux')
    def test_private_netem_helper_refuses_the_callers_network_namespace(self):
        # Deliberately pass the current namespace: refusal happens before any
        # privileged operation, so this is safe on a developer workstation.
        namespace = os.readlink('/proc/self/ns/net')
        result = subprocess.run([sys.executable, str(TEST_ROOT / 'weak-network/local-netem.py'), 'setup',
                                 '--parent-netns', namespace], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('host network is never modified', result.stderr)

    def test_netem_rejects_invalid_percentages_without_execution(self):
        for loss in ['101', '-1', '.', 'ge::25', 'ge:1:101']:
            result = subprocess.run(['sh', str(TEST_ROOT / 'weak-network/netem.sh'), 'apply', '--interface', 'test-veth',
                                     '--loss', loss], capture_output=True)
            self.assertNotEqual(result.returncode, 0, loss)


MOCK_CLIENT = '''#!/usr/bin/env python3
import json, os, signal, sys, time
from pathlib import Path
is_watch = Path(sys.argv[-1]).name == 'watch.toml'
started = time.monotonic()
def finish(*args):
    if is_watch:
        with open(os.environ['MOQCAST_WATCH_METRICS_PATH'], 'a') as f:
            f.write(json.dumps(dict(type='metrics_status', dropped_records=0)) + '\\n')
    sys.exit(0)
signal.signal(signal.SIGINT, finish)
while True:
    age = time.monotonic() - started
    if os.environ.get('MOCK_CRASH') and not is_watch and age > 1.2:
        sys.exit(9)
    if is_watch and not (os.environ.get('MOCK_STALL') and age > 0.7):
        epoch = time.time_ns() // 1000000
        with open(os.environ['MOQCAST_WATCH_METRICS_PATH'], 'a') as f:
            for kind in ['video', 'audio']:
                f.write(json.dumps(dict(type='object', kind=kind, at_epoch_ms=epoch,
                    t_ms=epoch-int(os.environ['MOQCAST_TEST_RUN_EPOCH_MS']),
                    capture_latency_ms=5, payload_bytes=100)) + '\\n')
    time.sleep(.03)
'''


@unittest.skipUnless(sys.platform.startswith('linux'), 'native driver requires Linux')
class RunnerTests(unittest.TestCase):
    def exercise(self, mode=None, failing_hook=False):
        with tempfile.TemporaryDirectory(prefix='moqcast-weak-test-') as directory:
            root = Path(directory)
            client = root / 'client.py'
            client.write_text(MOCK_CLIENT)
            client.chmod(0o755)
            output = root / 'run'
            env = {k: v for k, v in os.environ.items() if not k.startswith(('MOQCAST_', 'MOCK_'))
                   and k not in ('PUBLISH_CONFIG', 'WATCH_CONFIG')}
            env.update(MOQCAST_PUBLISH_BIN=str(client), MOQCAST_WATCH_BIN=str(client),
                       MOQCAST_NATIVE_WARMUP_S='1', MOQCAST_NATIVE_RECOVERY_S='1',
                       MOQCAST_LATENCY_WEAK_DURATION_MS='400', MOQCAST_NATIVE_MAX_RECOVERY_GAP_MS='300',
                       MOQCAST_LATENCY_OUTPUT_DIR=str(output), MOQCAST_E2E_RELAY_STATS_URL='http://127.0.0.1:1/stats',
                       MOQCAST_RATE_CONTROL_MODE='enforced', MOQCAST_E2E_ROOM_ID='isolated-test')
            if mode:
                env[mode] = '1'
            events = root / 'hooks'
            env['MOQCAST_WEAK_APPLY_COMMAND'] = 'echo apply >> ' + shlex.quote(str(events)) + ('; exit 1' if failing_hook else '')
            env['MOQCAST_WEAK_CLEAR_COMMAND'] = 'echo clear >> ' + shlex.quote(str(events))
            result = subprocess.run(['sh', str(TEST_ROOT / 'runners/latency-e2e-native.sh')], env=env,
                                    capture_output=True, text=True, timeout=20)
            self.assertTrue((output / 'summary.json').exists(), result.stdout + result.stderr)
            summary = json.loads((output / 'summary.json').read_text())
            self.assertIn('clear', events.read_text())
            self.assertIn('mode = "enforced"', (output / 'publish.toml').read_text())
            self.assertIn('room_id = "isolated-test"', (output / 'watch.toml').read_text())
            return result, summary

    def test_healthy_run_flushes_samples_and_passes(self):
        result, summary = self.exercise()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIsNone(summary['run_error'])
        self.assertGreater(summary['weak_start_ms'], 900)
        self.assertGreater(summary['run_end_ms'], summary['weak_end_ms'])

    def test_one_early_frame_does_not_hide_recovery_stall(self):
        result, _ = self.exercise('MOCK_STALL')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('no video received during recovery', result.stdout)

    def test_child_exit_fails_run_and_clears_network(self):
        result, summary = self.exercise('MOCK_CRASH')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('publish exited during test', summary['run_error'])

    def test_partial_apply_failure_still_clears_network(self):
        result, summary = self.exercise(failing_hook=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('network hook failed', summary['run_error'])


if __name__ == '__main__':
    unittest.main()
