"""Reconcile a 60-second ycbench ratio window from combined SSH worker logs."""

import argparse
from collections import Counter
from itertools import product
import json
from pathlib import Path
import re
import sys


SECONDS = 60
RATES = {'GET': 50_000, 'PUT': 10_000}
MATRIX = {(5, 5), (10, 5), (8, 7), (7, 8), (5, 10)}
COUNTS = ('planned', 'ok', 'failed', 'unsent', 'deadline')
PAIR_FIELDS = set(COUNTS) | {'gateway', 'worker', 'region', 'op', 'second'}
LOG_PREFIX = re.compile(r'^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} ')
SUMMARY = re.compile(
    r'(?P<region>[ab]) worker=(?P<worker>\d+) gateway=all-(?P<side>[ab]) '
    r'seed=\d+ start_ns=(?P<start_ns>\d+) elapsed=\S+ (?P<op>GET|PUT) '
    r'planned=(?P<planned>\d+) success=(?P<success>\d+) success/s=\d+\.\d{2} '
    r'latency_us=\{OK:(?P<ok>\d+) Unsent:(?P<unsent>\d+) '
    r'UnsentLimit:(?P<unsent_limit>\d+) UnsentLate:(?P<unsent_late>\d+) '
    r'Errors:map\[(?P<errors>.*)\] P50:(?P<p50>\d+) P99:(?P<p99>\d+)\}'
)
STATUS = re.compile(r'([A-Za-z0-9_]+)(?::"(?:[^"\\]|\\.)*")?:(\d+)(?: |$)')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def json_object(items):
    obj = dict(items)
    require(len(obj) == len(items), 'duplicate PAIR JSON field')
    return obj


def sum_counts(rows):
    totals = dict.fromkeys(COUNTS, 0)
    for row in rows:
        for key in COUNTS:
            totals[key] += row[key]
    return totals


def parse_summary(line, region, worker, start_ns):
    match = SUMMARY.fullmatch(line)
    require(match, 'malformed ycbench summary')
    groups = match.groupdict()
    side, gateway_side, op, errors = (groups.pop(k) for k in ('region', 'side', 'op', 'errors'))
    values = {k: int(v) for k, v in groups.items()}
    require((side, gateway_side, values['worker']) == (region, region, worker),
            'summary worker or region does not match logfile')
    require(values['start_ns'] == start_ns, f"summary start_ns {values['start_ns']} != {start_ns}")
    require(values['ok'] == values['success'], 'summary OK does not match success')
    require(values['unsent'] == values['unsent_limit'] + values['unsent_late'],
            'summary unsent does not match its breakdown')
    require(values['p50'] <= values['p99'] and (values['ok'] or not values['p99']),
            'inconsistent summary latency percentiles')
    statuses = Counter()
    pos = 0
    while pos < len(errors):
        entry = STATUS.match(errors, pos)
        require(entry and int(entry[2]) > 0, 'malformed summary failure statuses')
        statuses[entry[1]] += int(entry[2])
        pos = entry.end()
    return op, {k: values[k] for k in ('planned', 'ok', 'unsent', 'unsent_limit', 'unsent_late')} | {
        'failed': sum(statuses.values()), 'deadline': statuses['DeadlineExceeded'],
        'failure_statuses': dict(statuses), 'p99_us': values['p99'] if values['ok'] else None,
    }


def read_worker(path, region, worker, workers, gateways, start_ns):
    pairs, summaries = {}, {}
    with path.open(encoding='utf-8') as log:
        for number, line in enumerate(log, 1):
            line = LOG_PREFIX.sub('', line.rstrip('\r\n'), count=1)
            try:
                if line.startswith('PAIR '):
                    row = json.loads(line[5:], object_pairs_hook=json_object)
                    require(isinstance(row, dict) and row.keys() == PAIR_FIELDS, 'incorrect PAIR fields')
                    require(all(type(row[k]) is int and row[k] >= 0 for k in (*COUNTS, 'worker', 'second')),
                            'PAIR counts, worker and second must be nonnegative integers')
                    require(row['region'] == region and row['worker'] == worker,
                            'PAIR worker or region does not match logfile')
                    require(row['gateway'] in gateways and row['op'] in tuple(RATES) and row['second'] < SECONDS,
                            'invalid PAIR gateway, operation or second')
                    require(row['planned'] == row['ok'] + row['failed'] + row['unsent']
                            and row['deadline'] <= row['failed'], 'inconsistent PAIR counts')
                    key = row['gateway'], row['op'], row['second']
                    require(key not in pairs, f'duplicate PAIR {key}')
                    pairs[key] = row
                elif line.startswith(('a worker=', 'b worker=')):
                    op, summary = parse_summary(line, region, worker, start_ns)
                    require(op not in summaries, f'duplicate {op} summary')
                    summaries[op] = summary
            except ValueError as exc:
                raise ValueError(f'{path.name}:{number}: {exc}') from exc
    for gateway, op, second in product(gateways, RATES, range(SECONDS)):
        require((gateway, op, second) in pairs, f'{path.name}: missing PAIR {gateway} {op} second={second}')
    for op in RATES:
        require(op in summaries, f'{path.name}: missing {op} summary')
        for key, count in sum_counts(row for row in pairs.values() if row['op'] == op).items():
            require(count == summaries[op][key],
                    f'{path.name}: {op} {key} mismatch: PAIR={count}, summary={summaries[op][key]}')
        share, remainder = divmod(RATES[op], workers)
        expected = share + (worker < remainder)
        for second in range(SECONDS):
            planned = sum(pairs[g, op, second]['planned'] for g in gateways)
            require(planned == expected,
                    f'{path.name}: {op} second={second}: planned={planned}, expected {expected}')
    return pairs.values(), summaries


def aggregate(summaries):
    statuses = Counter()
    for summary in summaries:
        statuses.update(summary['failure_statuses'])
    latency = [s['p99_us'] for s in summaries if s['p99_us'] is not None]
    return sum_counts(summaries) | {
        'unsent_limit': sum(s['unsent_limit'] for s in summaries),
        'unsent_late': sum(s['unsent_late'] for s in summaries),
        'failure_statuses': dict(statuses),
        'p99_us': {'min': min(latency, default=None), 'max': max(latency, default=None)},
    }


def report(directory, gateway_count, worker_count, start):
    require((gateway_count, worker_count) in MATRIX, 'unsupported G W ratio')
    require(0 < start <= 9223372036, 'START must be Unix seconds representable in nanoseconds')
    start_ns = start * 10**9
    worker_names = ('load', 'load2', 'load3', 'load4', 'load5', 'gw10', 'gw9', 'gw8', 'gw7', 'gw6')
    workers = {f'{name}-{region}': {'region': region, 'worker': i}
               for region in 'ab' for i, name in enumerate(worker_names[:worker_count])}
    expected = {f'{host}.log' for host in workers}
    actual = {file.name for file in directory.iterdir() if file.suffix == '.log'} - {'before.log', 'after.log'}
    require(actual == expected,
            f'worker log set mismatch: missing={sorted(expected - actual)} unexpected={sorted(actual - expected)}')
    pairs = {region: {op: [] for op in RATES} for region in 'ab'}
    seconds = {region: {op: [[] for _ in range(SECONDS)] for op in RATES} for region in 'ab'}
    for host, info in workers.items():
        region, worker = info['region'], info['worker']
        gateways = [f'gw{i if i > 1 else ""}-{region}' for i in range(1, gateway_count + 1)]
        rows, info['ops'] = read_worker(directory / f'{host}.log', region, worker, worker_count, gateways, start_ns)
        buckets = {(gateway, op): [] for gateway, op in product(gateways, RATES)}
        for row in rows:
            buckets[row['gateway'], row['op']].append(row)
            seconds[region][row['op']][row['second']].append(row)
        for (gateway, op), bucket in buckets.items():
            pairs[region][op].append({'host': host, 'worker': worker, 'gateway': gateway} | sum_counts(bucket))
    regions = {region: {} for region in 'ab'}
    for region, op in product('ab', RATES):
        by_second = [{'second': i} | sum_counts(bucket) for i, bucket in enumerate(seconds[region][op])]
        summaries = [w['ops'][op] for w in workers.values() if w['region'] == region]
        regions[region][op] = aggregate(summaries) | {
            'pairs': sorted(pairs[region][op], key=lambda p: -(p['failed'] + p['unsent'])),
            'by_second': by_second,
        }
    return {
        'complete': True, 'start_ns': start_ns, 'seconds': SECONDS, 'gateways': gateway_count,
        'workers_per_region': worker_count, 'worker_count': len(workers), 'workers': workers,
        'totals': {op: aggregate([w['ops'][op] for w in workers.values()]) for op in RATES},
        'regions': regions,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path, metavar='DIR')
    parser.add_argument('gateways', type=int, metavar='G')
    parser.add_argument('workers', type=int, metavar='W')
    parser.add_argument('start', type=int, metavar='START')
    args = parser.parse_args()
    try:
        result = report(args.directory, args.gateways, args.workers, args.start)
    except (OSError, ValueError) as exc:
        print(json.dumps({'complete': False, 'error': str(exc)}))
        print(exc, file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
