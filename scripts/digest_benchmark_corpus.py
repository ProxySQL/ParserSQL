#!/usr/bin/env python3
"""Prepare reproducible MySQL and PostgreSQL digest benchmark inputs.

MySQL uses static statements corroborated by upstream recorded test results.
PostgreSQL uses the full committed compatibility baseline.
"""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import subprocess

from mysql_compat.run import PINS

ROOT = Path(__file__).resolve().parents[1]
SQL_START = frozenset('SELECT WITH TABLE VALUES INSERT UPDATE DELETE REPLACE SET CREATE ALTER DROP RENAME TRUNCATE SHOW USE BEGIN START STOP COMMIT ROLLBACK SAVEPOINT RELEASE PREPARE EXECUTE DEALLOCATE GRANT REVOKE LOCK UNLOCK EXPLAIN DESCRIBE DESC CALL DO LOAD RESET ANALYZE OPTIMIZE CHECK REPAIR FLUSH KILL HELP CHANGE PURGE INSTALL UNINSTALL HANDLER XA GET SIGNAL RESIGNAL'.split())
DIRECTIVES = frozenset('connect connection disconnect dirty_close source echo error eval send reap query query_vertical query_get_value let inc dec while if end sleep real_sleep exec system perl write_file append_file remove_file remove_files_wildcard copy_file move_file mkdir rmdir list_files cat_file diff_files replace_result replace_regex replace_column replace_numeric_round sorted_result lower_case_result vertical_results horizontal_results disable_query_log enable_query_log disable_result_log enable_result_log disable_warnings enable_warnings disable_abort_on_error enable_abort_on_error disable_ps_protocol enable_ps_protocol disable_prepare_warnings enable_prepare_warnings disable_cursor_protocol enable_cursor_protocol disable_reconnect enable_reconnect disable_metadata enable_metadata disable_info enable_info skip require die exit enable_connect_log disable_connect_log save_master_pos sync_with_master sync_slave_with_master shutdown_server start_server'.split())
WORD = re.compile(r'^\s*([A-Za-z_]+)\b')
SYNTAX_ERROR = re.compile(r'^ERROR\s+42000:.*(?:syntax|check the manual)', re.I)


def static_statements(text):
    """Split static SQL at mysqltest's active delimiter, preserving routine bodies.

    mysqltest directives and generated SQL are excluded. The transcript filter
    is necessary because control-flow and source includes are never evaluated.
    """
    delimiter = ';'
    parts = []
    start = 0
    quote = None
    block = False
    skip_file = False
    for number, line in enumerate(text.splitlines(keepends=True), 1):
        stripped = line.lstrip()
        if skip_file:
            if stripped.strip() == 'EOF':
                skip_file = False
            continue
        if not parts and quote is None and not block:
            directive = stripped[2:].lstrip() if stripped.startswith('--') else stripped
            if directive.lower().startswith('delimiter '):
                value = directive.split(None, 1)[1].strip()
                if value.endswith(delimiter):
                    value = value[:-len(delimiter)].strip()
                if value and not any(ch.isspace() for ch in value):
                    delimiter = value
                continue
            first = WORD.match(directive)
            if first and first[1].lower() in {'perl', 'write_file', 'append_file'}:
                skip_file = True
                continue
            # --send and --eval can generate or asynchronously execute SQL.
            if stripped.startswith(('#', '--')) or not stripped.strip():
                continue
            first = WORD.match(stripped)
            if not first or first[1].upper() not in SQL_START or first[1].lower() in DIRECTIVES:
                continue
            start = number
        i = 0
        while i < len(line):
            c = line[i]
            if quote is not None:
                if c == '\\' and quote != '`' and i + 1 < len(line):
                    parts.append(line[i:i+2]); i += 2; continue
                if c == quote:
                    if i + 1 < len(line) and line[i+1] == quote:
                        parts.append(line[i:i+2]); i += 2; continue
                    quote = None
            elif block:
                if line.startswith('*/', i):
                    parts.append('*/'); i += 2; block = False; continue
            elif line.startswith(delimiter, i):
                sql = ''.join(parts).strip()
                if sql:
                    yield start, sql, delimiter
                parts.clear(); i += len(delimiter)
                # mysqltest top-level commands normally occupy their own lines.
                if not line[i:].strip() or line[i:].lstrip().startswith(('#', '--')):
                    break
                first = WORD.match(line[i:])
                if not first or first[1].upper() not in SQL_START:
                    break
                start = number
                continue
            elif line.startswith('/*', i):
                block = True; parts.append('/*'); i += 2; continue
            elif c == '#' or (line.startswith('--', i) and (i+2 == len(line) or line[i+2].isspace())):
                parts.append('\n'); break
            elif c in "'\"`":
                quote = c
            parts.append(c); i += 1
        if not ''.join(parts).strip():
            parts.clear()


def transcript_matches(source, delimiter, transcript):
    """Match an exact echoed SQL statement on line boundaries."""
    needle = source + delimiter
    matches = []
    offset = transcript.find(needle)
    while offset >= 0:
        end = offset + len(needle)
        if (offset == 0 or transcript[offset - 1] == '\n') and (end == len(transcript) or transcript[end] == '\n'):
            next_end = transcript.find('\n', end+1)
            following = transcript[end+1:next_end if next_end >= 0 else len(transcript)]
            if SYNTAX_ERROR.match(following):
                state = 'SYNTAX_REJECTED'
            elif following.startswith('ERROR '):
                state = 'SERVER_ERROR'
            else:
                state = 'RECORDED_SUCCESS'
            matches.append(state)
        offset = transcript.find(needle, offset+1)
    return matches


def extract(source, version):
    revision = subprocess.check_output(['git', '-C', str(source), 'rev-parse', 'HEAD'], text=True).strip()
    if revision != PINS[version]:
        raise ValueError(f'Expected {PINS[version]}, found {revision}')
    tests = source / 'mysql-test/t'
    results = source / 'mysql-test/r'
    rows = {}
    counts = Counter()
    for test in sorted(tests.glob('*.test')):
        result = results / (test.stem + '.result')
        if not result.is_file():
            counts['missing_transcript'] += 1; continue
        counts['files'] += 1
        transcript = result.read_text(errors='surrogateescape')
        for line, sql, delimiter in static_statements(test.read_text(errors='surrogateescape')):
            counts['static_statements'] += 1
            states = transcript_matches(sql, delimiter, transcript)
            if not states:
                counts['unmatched'] += 1; continue
            if len(set(states)) != 1:
                counts['ambiguous'] += 1; continue
            state = states[0]
            if state == 'SERVER_ERROR':
                counts['server_error'] += 1; continue
            # PREPARE can reject the SQL inside a string, and CALL/EXECUTE can
            # report an error from a different statement. These are not negative
            # syntax witnesses for the outer statement.
            if state == 'SYNTAX_REJECTED' and WORD.match(sql)[1].upper() in {'PREPARE', 'EXECUTE', 'CALL'}:
                counts['indirect_syntax_error'] += 1
                continue
            # Preserve exact literal bytes, comments and spacing in the actual input.
            key = hashlib.sha256(sql.encode('utf-8', 'surrogateescape')).hexdigest()[:24]
            previous = rows.get(key)
            if previous and previous['oracle'] != state:
                previous['oracle'] = 'AMBIGUOUS'
            elif previous is None:
                rows[key] = dict(id=key, sql=sql, oracle=state, source=str(test.relative_to(source)), line=line)
            counts[state] += 1
    corpus = sorted((r for r in rows.values() if r['oracle'] != 'AMBIGUOUS'), key=lambda r:r['id'])
    print('Extraction', dict(counts), 'unique', len(corpus))
    return dict(version=version, commit=revision, extraction=dict(counts), cases=corpus)



def write_hex(path, queries):
    with path.open('w', encoding='ascii', newline='\n') as stream:
        for query in queries:
            stream.write(query.encode('utf-8', 'surrogateescape').hex() + '\n')
    print(f'{path.name}: {len(queries)} queries, SHA256 {hashlib.sha256(path.read_bytes()).hexdigest()}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mysql-source', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    mysql = extract(args.mysql_source, '8.4.8')
    write_hex(args.output / 'mysql.hex', [row['sql'] for row in mysql['cases']
                                        if row['oracle'] == 'RECORDED_SUCCESS'])
    with (ROOT / 'tests/pg_compat/expected_results.jsonl').open(encoding='utf-8') as stream:
        pg = [json.loads(line)['sql'] for line in stream]
    write_hex(args.output / 'pgsql.hex', pg)


if __name__ == '__main__':
    main()
