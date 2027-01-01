#!/usr/bin/env python3
"""Publish the hot leaf functions from native macOS sample reports."""
import argparse
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profiles', type=Path)
    args = parser.parse_args()
    print('## Native ARM64 digest CPU sampling\n')
    print('Each profile samples a warmed single-threaded corpus workload for eight seconds at 1 ms intervals. '
          'The full call trees and throughput logs are available in the profile artifact.\n')
    for path in sorted(args.profiles.glob('*.txt')):
        lines = path.read_text(errors='replace').splitlines()
        print(f'### {path.stem}\n')
        for index, line in enumerate(lines):
            if line.startswith('Sort by top of stack'):
                rows = []
                for row in lines[index + 1:]:
                    if not row.strip() or not row[0].isspace():
                        break
                    rows.append(row.strip())
                print('```text\n' + '\n'.join(rows[:12]) + '\n```\n')
                break
        else:
            print('See the full sampling report in the artifact.\n')


if __name__ == '__main__':
    main()
