#!/usr/bin/env python3
"""Summarize matched SIMD/scalar benchmark runs in a Markdown table."""
import argparse
import csv
from pathlib import Path
from statistics import median


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('results', type=Path)
    args = parser.parse_args()
    runs = {}
    for variant in ('neon', 'scalar'):
        for repeat in (1, 2):
            with (args.results / f'{variant}-{repeat}.csv').open() as stream:
                rows = list(csv.DictReader(stream))
            runs[variant, repeat] = {(row['dialect'], row['workload']): row for row in rows}
    expected = {(dialect, workload) for dialect in ('MySQL', 'PostgreSQL')
                for workload in ('corpus', 'corpus_lowercase')}
    if any(set(rows) != expected for rows in runs.values()):
        raise ValueError('Missing or unexpected benchmark workload')
    print('## Full SQL corpus digest throughput (ARM64)\n')
    print('Two alternating runs per variant, at least two seconds per corpus and option. '
          'Queries are shuffled using the same fixed seed and processed without query caches.\n')
    print('| Dialect | Lowercase | Queries | Input MiB | Scalar QPS | NEON QPS | Speedup |')
    print('|---|---|---:|---:|---:|---:|---:|')
    for dialect, workload in sorted(expected):
        key = dialect, workload
        rows = [run[key] for run in runs.values()]
        counts = {(row['corpus_queries'], row['corpus_bytes']) for row in rows}
        if len(counts) != 1:
            raise ValueError(f'Corpus sizes differ for {key}')
        count, size = map(int, counts.pop())
        rates = {variant: median(float(runs[variant, repeat][key]['queries_per_second'])
                                 for repeat in (1, 2)) for variant in ('neon', 'scalar')}
        if min(rates.values()) <= 0:
            raise ValueError(f'Invalid throughput for {key}')
        print(f"| {dialect} | {'On' if workload.endswith('lowercase') else 'Off'} | {count:,} | "
              f"{size / 1048576:.2f} | {rates['scalar']:,.0f} | {rates['neon']:,.0f} | "
              f"{rates['neon'] / rates['scalar']:.3f}× |")


if __name__ == '__main__':
    main()
