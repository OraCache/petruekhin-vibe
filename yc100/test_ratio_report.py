import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).with_name('ratio_report.py')
START = 1760000000


class RatioReportTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def write_window(self, gateways=5, workers=5):
        names = ('load', 'load2', 'load3', 'load4', 'load5', 'gw10', 'gw9', 'gw8', 'gw7', 'gw6')
        (self.root / 'before.log').write_text('precheck results\n')
        for region in 'ab':
            for worker, name in enumerate(names[:workers]):
                lines = ['Warning: Permanently added host to the list of known hosts.']
                for op, regional_rate in [('GET', 50_000), ('PUT', 10_000)]:
                    has_loss = (region, worker, op) == ('a', 0, 'GET')
                    per_worker = len(range(worker, regional_rate, workers))
                    for gateway in range(gateways):
                        gateway_suffix = gateway + 1 if gateway else ''
                        per_pair = len(range(gateway, per_worker, gateways))
                        for second in range(60):
                            failed = 3 if has_loss and gateway == 0 and second == 17 else 0
                            unsent = 2 if has_loss and gateway == 1 and second == 17 else 0
                            row = dict(gateway=f'gw{gateway_suffix}-{region}', worker=worker,
                                       region=region, op=op, second=second, planned=per_pair,
                                       ok=per_pair - failed - unsent, failed=failed, unsent=unsent,
                                       deadline=2 if failed else 0)
                            lines.append('PAIR ' + json.dumps(row))
                    planned = 60 * per_worker
                    ok = planned - 5 * has_loss
                    errors = (r'DeadlineExceeded:"context deadline exceeded":2 '
                              r'Unavailable:"transport [closing]: \"retry\"":1') if has_loss else ''
                    lines.append(
                        f'2026/12/23 12:00:00 {region} worker={worker} gateway=all-{region} '
                        f'seed={970 + worker} start_ns={START * 10**9} elapsed=1m0.01s '
                        f'{op} planned={planned} success={ok} success/s={ok / 60:.2f} '
                        f'latency_us={{OK:{ok} Unsent:{2 * has_loss} UnsentLimit:{has_loss:d} '
                        f'UnsentLate:{has_loss:d} Errors:map[{errors}] P50:10 P99:{50 + worker}}}')
                if region == 'a' and worker == 0:
                    lines.append('2026/12/23 12:00:00 errors or unsent')
                (self.root / f'{name}-{region}.log').write_text('\n'.join(lines) + '\n')

    def run_report(self, g=5, w=5):
        return subprocess.run([sys.executable, str(SCRIPT), str(self.root), str(g), str(w), str(START)],
                              capture_output=True, text=True, timeout=5)

    def assert_incomplete(self, diagnostic):
        result = self.run_report()
        self.assertNotEqual(result.returncode, 0)
        report = json.loads(result.stdout)
        self.assertFalse(report['complete'])
        self.assertIn(diagnostic, report['error'])

    def test_complete_even_with_timeouts_and_unsent(self):
        self.write_window()
        (self.root / 'after.log').write_text('postcheck results\n')
        result = self.run_report()
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertTrue(report['complete'])
        self.assertEqual(report['start_ns'], 1760000000000000000)
        self.assertEqual(report['worker_count'], 10)
        self.assertEqual(report['workers']['load-a']['worker'], 0)
        self.assertEqual(report['workers']['load5-b']['worker'], 4)
        get = report['totals']['GET']
        self.assertEqual({key: get[key] for key in ('planned', 'ok', 'failed', 'unsent', 'deadline')},
                         dict(planned=6000000, ok=5999995, failed=3, unsent=2, deadline=2))
        self.assertEqual(get['failure_statuses'], {'DeadlineExceeded': 2, 'Unavailable': 1})
        self.assertEqual(get['p99_us'], {'min': 50, 'max': 54})
        self.assertEqual(report['totals']['PUT']['ok'], 1200000)
        local = report['regions']['a']['GET']
        self.assertEqual(local['pairs'][0]['host'], 'load-a')
        self.assertEqual(local['pairs'][0]['gateway'], 'gw-a')
        self.assertEqual(local['pairs'][0]['failed'], 3)
        self.assertEqual(local['by_second'][17]['unsent'], 2)
        self.assertEqual(local['by_second'][17]['deadline'], 2)
        self.assertEqual(local['by_second'][17]['planned'], 50000)

    def test_every_ratio_has_exact_physical_workers(self):
        root = self.root
        for g, w, borrowed in [(5, 5, ()), (10, 5, ()), (8, 7, (10, 9)),
                               (7, 8, (10, 9, 8)), (5, 10, (10, 9, 8, 7, 6))]:
            with self.subTest(g=g, w=w):
                self.root = root / f'g{g}w{w}'
                self.root.mkdir()
                self.write_window(g, w)
                result = self.run_report(g, w)
                self.assertEqual(result.returncode, 0, result.stderr)
                report = json.loads(result.stdout)
                self.assertEqual(report['worker_count'], 2 * w)
                for region in 'ab':
                    for i, gateway in enumerate(borrowed, 5):
                        self.assertEqual(report['workers'][f'gw{gateway}-{region}']['worker'], i)
                    self.assertEqual(len(report['regions'][region]['PUT']['pairs']), g * w)

    def test_requires_exact_worker_files(self):
        self.write_window()
        (self.root / 'load-a.log').rename(self.root / 'gw6-a.log')
        self.assert_incomplete("missing=['load-a.log'] unexpected=['gw6-a.log']")

    def test_rejects_wrong_worker_plan_even_when_regional_totals_match(self):
        self.write_window()
        for host, delta in [('load-a', 1), ('load2-a', -1)]:
            log = self.root / f'{host}.log'
            lines = log.read_text().splitlines(keepends=True)
            for i, diff in [(1, delta), (2, -delta)]:
                row = json.loads(lines[i][5:])
                row['planned'] += diff
                row['ok'] += diff
                lines[i] = 'PAIR ' + json.dumps(row) + '\n'
            log.write_text(''.join(lines))
        self.assert_incomplete('GET second=0: planned=10001, expected 10000')

    def test_rejects_malformed_or_incomplete_evidence(self):
        self.write_window()
        worker = self.root / 'load-a.log'
        lines = worker.read_text().splitlines(keepends=True)
        pair = lines[1]
        summary = next(line for line in lines if ' GET planned=' in line)
        for original, changed, diagnostic in (
            (pair, '', 'missing PAIR'),
            (pair, pair * 2, 'duplicate PAIR'),
            (pair, pair.replace('"worker": 0', '"worker": 1'), 'PAIR worker or region'),
            (pair, pair.replace('"gw-a"', '"gw6-a"'), 'invalid PAIR gateway'),
            (pair, pair.replace('"second": 0', '"second": false'), 'nonnegative integers'),
            (pair, pair.replace('"ok": 2000', '"ok": 1999'), 'inconsistent PAIR counts'),
            (summary, '', 'missing GET summary'),
            (summary, summary * 2, 'duplicate GET summary'),
            (summary, summary.replace('worker=0', 'worker=1'), 'summary worker or region'),
            (summary, summary.replace(str(START), str(START + 1)), 'summary start_ns'),
            (summary, summary.replace('DeadlineExceeded', 'Canceled'), 'GET deadline mismatch'),
            (summary, summary.replace('exceeded":2', 'exceeded":1'), 'GET failed mismatch'),
        ):
            with self.subTest(diagnostic=diagnostic):
                self.assertNotEqual(original, changed)
                worker.write_text(''.join(changed if line == original else line for line in lines))
                self.assert_incomplete(diagnostic)


if __name__ == '__main__':
    unittest.main()
