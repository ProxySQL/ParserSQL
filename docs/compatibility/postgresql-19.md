# PostgreSQL 19 grammar

The PostgreSQL dialect follows the grammar of PostgreSQL 19.0. This note lists
what changed between the grammar of 18.4 and that of 19.0, what the parser
does with each change, and what it does not cover.

## Sources and method

The inventory is the difference between the two releases of the three files
that make the server's raw parser:

- `src/backend/parser/gram.y` (about 685 changed lines),
- `src/include/parser/kwlist.h` (five keywords added),
- `src/backend/parser/scan.l` (`standard_conforming_strings`, see below).

`parser.c` and `scansup.c` did not change in substance. Each item was read
against the PostgreSQL 19 release notes and the reference pages of the
commands concerned.

Every accept and reject case of `tests/test_pg19_grammar.cpp` was checked on a
PostgreSQL 19.0 server with the extended-protocol Parse message, as in
`tests/test_pg_accept_reject.cpp`: a statement is rejected when the server's
raw parser reports the error, and accepted otherwise. An error of parse
analysis (a missing relation, an unknown option name, a clause that the
function does not support) is an accepted statement: the parser does not
resolve names or check semantics.

## Keywords

PostgreSQL 19 adds five keywords, all unreserved:

| Keyword | Label without `AS` |
| --- | --- |
| `IGNORE` | no |
| `LSN` | yes |
| `REPACK` | yes |
| `RESPECT` | no |
| `WAIT` | yes |

They remain valid table, column, function, type and alias names. Two
consequences are changes of behaviour against 18:

- `IGNORE` and `RESPECT` cannot be a column label without `AS` any more:
  `SELECT a ignore FROM t` is a syntax error, `SELECT a AS ignore FROM t` is
  not. The same holds in `RETURNING`. Table aliases are not affected.
- The few positions that take an identifier that is no keyword at all reject
  the five words: the field of `EXTRACT(field FROM ...)`, the zone of
  `SET TIME ZONE zone`, and a parameter name of the old `CREATE AGGREGATE`
  syntax. Quoting the word makes it an identifier again.

## New statements

| Statement | Statement type | Depth |
| --- | --- | --- |
| `REPACK [ ( option [, ...] ) ] [ table [ ( column [, ...] ) ] ] [ USING INDEX [ index ] ]` | `StmtType::REPACK` | `NODE_PG_COMMAND_STMT` with the option list, the relation name, the column list and the index name as children, like `CLUSTER` and `REINDEX` |
| `WAIT FOR LSN 'lsn' [ WITH ( option [, ...] ) ]` | `StmtType::WAIT` | `NODE_PG_COMMAND_STMT` with the LSN string literal and the option list as children |

Option lists are the server's generic utility option list: any option name
that is not a reserved keyword (and `ANALYZE`), with an optional boolean,
identifier, string or signed numeric value. The server checks the option
names when it runs the statement, so the parser accepts names it does not
know. `REPACK USING INDEX` needs no table; an index name needs one.

`CLUSTER` keeps `StmtType::CLUSTER`. (The server now builds the same parse
node for `CLUSTER` and `REPACK`.)

## Changed statements

| Change | Depth |
| --- | --- |
| `CHECKPOINT ( option [, ...] )` | the generic option list as a child of the command node; `CHECKPOINT` alone is unchanged |
| `SET name { TO \| = } NULL`, with `SET LOCAL` and `SET SESSION` | `NODE_VAR_ASSIGNMENT` with one `NODE_LITERAL_NULL` value; `NULL` is the whole value, never an element of a value list |
| the same in `ALTER ROLE ... SET`, `ALTER DATABASE ... SET`, `ALTER SYSTEM SET` and the `SET` clause of `CREATE`/`ALTER FUNCTION`, `PROCEDURE` and `ROUTINE` | a `NULL` syntax child of the setting clause |
| `COPY ... TO ... (FORMAT json)`, option `FORCE_ARRAY [ boolean ]`, and the old-style `COPY ... TO ... JSON` | `NODE_COPY_OPTION` children, like the other formats and options |
| `CREATE`/`ALTER FOREIGN DATA WRAPPER ... CONNECTION function` and `NO CONNECTION` | a clause of the statement, like `HANDLER` and `VALIDATOR` |
| `CREATE PUBLICATION ... FOR ALL TABLES EXCEPT ( TABLE table [, ...] )`, `FOR ALL SEQUENCES`, both in one list, and `ALTER PUBLICATION ... SET ALL ...` | see "Publications and subscriptions" |
| `CREATE SUBSCRIPTION ... SERVER server PUBLICATION ...`, `ALTER SUBSCRIPTION ... SERVER server`, `ALTER SUBSCRIPTION ... REFRESH SEQUENCES` | see "Publications and subscriptions" |

Two additions of the release notes need no grammar: `COPY ... (ON_ERROR
set_null)` and `COPY ... (HEADER 2)` are values of options the parser already
read.

### Publications and subscriptions

The parser did not read `CREATE PUBLICATION`, `ALTER PUBLICATION`,
`CREATE SUBSCRIPTION`, `ALTER SUBSCRIPTION` and `DROP SUBSCRIPTION` at all
before. The PostgreSQL 19 additions belong to these statements, so the whole
statements are parsed now, in their 18 and 19 forms, as `NODE_PG_DDL_STMT`
trees (`StmtType::CREATE`, `ALTER`, `DROP`):

- publication objects: `TABLE` entries with `ONLY`, `*`, a column list and a
  `WHERE ( expression )` row filter (the expression is a full expression
  tree); `TABLES IN SCHEMA` entries with a name or `CURRENT_SCHEMA`; an entry
  without a keyword continues the kind of the entry before it, and the first
  entry must name its kind, as the server requires;
- `FOR ALL TABLES [ EXCEPT ( TABLE ... ) ]` and `FOR ALL SEQUENCES`, each at
  most once;
- `WITH ( name [= value] [, ...] )` definition lists;
- the `ALTER` actions (`SET`, `ADD`, `DROP`, `CONNECTION`, `SERVER`,
  `REFRESH PUBLICATION`, `REFRESH SEQUENCES`, `ENABLE`, `DISABLE`, `SKIP`,
  `RENAME TO`, `OWNER TO`).

`ALTER SYSTEM { SET | RESET }` and `ALTER DATABASE name { SET | RESET }` were
not read either and are parsed now, for the same reason (`... SET name TO
NULL`).

## New clauses

| Clause | Tree | Emitted as |
| --- | --- | --- |
| `function(...) [ FILTER (...) ] { IGNORE \| RESPECT } NULLS [ OVER ... ]` | `NODE_PG_NULL_TREATMENT`, value `IGNORE NULLS` or `RESPECT NULLS`, wrapping the call (or its `NODE_AGGREGATE_FILTER`); `NODE_WINDOW_FUNCTION` wraps it when `OVER` follows | the call, the clause, then `OVER ...` |
| `INSERT ... ON CONFLICT [ target ] DO SELECT [ FOR { UPDATE \| NO KEY UPDATE \| SHARE \| KEY SHARE } ] [ WHERE condition ]` | `NODE_CONFLICT_ACTION` with value `SELECT`; children: an optional `NODE_PG_ROW_LOCK` (the strength) and an optional `NODE_WHERE_CLAUSE` | `DO SELECT [FOR ...] [WHERE ...]` |

The null treatment follows an ordinary function call only, as in the server's
grammar: not `COALESCE` and the other functions with their own syntax, not
the SQL/JSON aggregates, and not a function in `FROM` or in an index
definition. The server accepts the clause syntactically on any call, with or
without `OVER`, and decides in parse analysis which functions support it; so
does the parser. `DO SELECT` takes a lock strength only: no `OF`, `NOWAIT` or
`SKIP LOCKED`.

`IGNORE` or `RESPECT` after a call is a null treatment only when `NULLS`
follows and the word after `NULLS` is not `FIRST` or `LAST`; the server
decides with the same lookahead. Otherwise the word is a name for what
follows the call. In `CREATE INDEX i ON t (f(a) ignore)` and
`CREATE INDEX i ON t (f(a) ignore NULLS FIRST)` it is the operator class of
the key (likewise in a partition key and in an exclusion constraint), and
`ORDER BY f(a) IGNORE NULLS NULLS FIRST` is a null treatment followed by a
sort order.

The local engine does not execute these clauses: the plan builder refuses a
statement that contains them, as it does for the other PostgreSQL constructs
it has no operator for.

## Removed or changed

| Change in 19 | Parser |
| --- | --- |
| `standard_conforming_strings` is always on in the server; `escape_string_warning` is gone | The default was already on. `ParserConfig::pg_standard_conforming_strings = false` remains for clients of older servers. `SET standard_conforming_strings = off` is still valid syntax; the server refuses the value when it runs the statement. |
| `IGNORE`, `RESPECT` as labels without `AS` | rejected, see "Keywords" |
| the five new keywords where a non-keyword identifier is required | rejected, see "Keywords" |

The grammar of `CLUSTER`, `ANALYZE`, `REINDEX`, `FETCH`, `CREATE CONSTRAINT
TRIGGER`, `XMLFOREST`/`XMLATTRIBUTES` and `IS JSON` was rewritten in 19
without a change in what it accepts (shared option-list rules, renamed
nonterminals, error messages, node fields).

## Predicates and SET forms with their own nodes

These exist since long before 19. They were only partly parsed, and are
complete now:

| Syntax | Tree | Emitted as |
| --- | --- | --- |
| `a [NOT] BETWEEN SYMMETRIC x AND y`, `a [NOT] BETWEEN ASYMMETRIC x AND y` | `NODE_PG_BETWEEN`, value `SYMMETRIC` or `ASYMMETRIC`, children operand, low, high; `NOT` is the usual `NODE_UNARY_OP` around it | as written |
| `a IS [NOT] UNKNOWN`, `a IS [NOT] DOCUMENT`, `a IS [NOT] [NFC \| NFD \| NFKC \| NFKD] NORMALIZED` | `NODE_PG_IS_PREDICATE`, value the predicate in capitals (`IS NOT NFC NORMALIZED`), one operand child | operand, then the value |
| `SET [LOCAL \| SESSION] XML OPTION { DOCUMENT \| CONTENT }` | `NODE_VAR_ASSIGNMENT` to `xmloption` with `FLAG_SET_PG_XML_OPTION` | as written |
| `SET [LOCAL \| SESSION] TIME ZONE value` | `NODE_VAR_ASSIGNMENT` to `timezone` with `FLAG_SET_PG_TIME_ZONE`; the value is a string, a non-keyword identifier, a signed number, an hour/minute interval constant, `DEFAULT` or `LOCAL`, as the server's grammar has it | as written |

A plain `BETWEEN` keeps `NODE_BETWEEN`: a consumer that knows only that node
never sees a symmetric range as an ordinary one.

`SET TIME ZONE value` was emitted as `SET timezone = value` before. That is
not valid SQL for an interval value and means something else for `LOCAL`, so
the emitter now prints the statement as written, and the AST digest of a
`SET TIME ZONE` statement is `SET TIME ZONE ?` (the text the token digest
always had). An arbitrary expression as the zone (`SET TIME ZONE 1 + 2`) was
accepted and is a syntax error now, as on the server.

## Neighbouring forms corrected to the server's grammar

Checking the forms above on the server showed differences in the forms next
to them. They were corrected in the same change; each case is in
`tests/test_pg19_grammar.cpp`.

| Form | Before | Now, as the server |
| --- | --- | --- |
| lower bound of `BETWEEN` | an expression without comparison; `COLLATE` and `AT TIME ZONE` accepted | a restricted expression (the server's `b_expr`): `1 BETWEEN 1 = 1 AND 3` and `x IS DISTINCT FROM y` as a bound are accepted; `NOT`, `COLLATE`, `AT TIME ZONE`, `LIKE`, `IN`, `IS NULL` and a quantified comparison (`b = ANY (c)`) need parentheses. A subscript inside the bound holds any expression (`a BETWEEN b[c IS NULL] AND e`). |
| a subscript in an operand of `POSITION(a IN b)` or in a column default | a restricted expression, like the operand around it: `POSITION(b[c AND d] IN e)` and `DEFAULT b[c IS NULL]` rejected | any expression |
| a quantified comparison as an operand of `POSITION` | `POSITION(a = ANY (b) IN c)` accepted | rejected; it needs parentheses |
| a predicate after `BETWEEN` or `LIKE` | `1 BETWEEN 1 AND 2 IN (true)`, `'a' LIKE 'b' IN (true)` accepted | rejected: these rules end in an operand and do not chain with `BETWEEN`, `IN`, `LIKE`, `ILIKE`, `SIMILAR TO` or their `NOT` forms. `IN (...)` ends in a parenthesis and chains. |
| `IS [NOT] DISTINCT FROM` followed by `IS` | `x IS DISTINCT FROM y IS NULL` accepted | rejected; the postfix tests chain (`x IS NULL IS NULL`) |
| `WHERE CURRENT OF cursor` | accepted in the `WHERE` clauses of `ON CONFLICT`; `WHERE current = 1` rejected in `UPDATE` and `DELETE` | only in `UPDATE` and `DELETE`; a column named `current` is a condition |
| `SUBSTRING(a, b)` | took `FILTER` and `OVER` | takes neither, like `COALESCE` |
| `SET` clause of `CREATE FUNCTION` and `CREATE PROCEDURE` | any keyword as a value; no `TIME ZONE`, `XML OPTION` or `RESET` | the rule `ALTER FUNCTION` uses |
| `SET name TO DEFAULT, a` and `SET name TO a, DEFAULT` | accepted | rejected: `DEFAULT`, like `NULL`, is the whole value |
| `SET SCHEMA DEFAULT` | accepted | rejected: `DEFAULT` belongs to `SET NAMES` |
| option values of `REINDEX` and `CLUSTER` | no `U&'...'` string | accepted |

The emitter was corrected with them. `NOT` over `BETWEEN`, `IN`, `LIKE` (and
`REGEXP` in MySQL) was always printed in the infix form, `c NOT BETWEEN d AND
e`. That is another expression when the predicate is the operand of a tighter
operator: `a + NOT c BETWEEN d AND e` came out as `a + c NOT BETWEEN d AND e`,
which is `(a + c) NOT BETWEEN d AND e`, and `a BETWEEN b AND NOT c BETWEEN d
AND e` came out as text that does not parse. The prefix form is kept now where
the predicate is an operand of arithmetic or of another operator of that
strength, of `LIKE` and its `ESCAPE`, of `AT TIME ZONE`, of a sign, or a bound
of `BETWEEN`. The infix form remains everywhere else: at the top of an
expression, in parentheses and argument lists, and after `AND` and `OR`; in
PostgreSQL also after a comparison and `IS [NOT] DISTINCT FROM`, which bind
more loosely than the predicates there; in MySQL also after `XOR`. The change
applies to both dialects and to both `NODE_BETWEEN` and `NODE_PG_BETWEEN`; the
AST digest of such a statement follows the emitted text.

## Changes for existing users of the tree

Most of this work adds statements, nodes and flags that did not exist. Three
changes alter what a consumer already received for input it already parsed:

**`SET` clause of `CREATE FUNCTION` and `CREATE PROCEDURE`.** The clause is
read by the rule of `ALTER FUNCTION` now, and its values have the tree of that
rule:

| | Before | Now |
| --- | --- | --- |
| a word or a number as the value (`SET search_path = a, b`, `SET work_mem = 64`, `SET x = 1.5`) | a DDL-syntax node holding the text | `NODE_IDENTIFIER`, `NODE_LITERAL_INT`, `NODE_LITERAL_FLOAT`; a string stays `NODE_LITERAL_STRING` |
| `SET name TO DEFAULT`, `SET name TO NULL` | the word as the one element of the value list | the word as a syntax child of the clause, without a list |
| AST digest | numbers kept: `... SET work_mem = 64 AS ?` | numbers replaced: `... SET work_mem = ? AS ?` |
| a quoted word as the value (`SET search_path = "A b"`) | emitted without its quotes | emitted with them |
| a reserved word as the value (`SET x = select`), `DEFAULT, 1`, `NULL, 1` | accepted | rejected, as on the server |

**`SET TIME ZONE`.** The tree is the one it was, a `NODE_VAR_ASSIGNMENT` to
`timezone`, with `FLAG_SET_PG_TIME_ZONE` added. The statement is emitted as
written (`SET TIME ZONE 'UTC'`) instead of as `SET timezone = 'UTC'`, its AST
digest is `SET TIME ZONE ?` instead of `SET timezone = ?`, and an expression
as the zone is rejected. See "Predicates and SET forms with their own nodes".

**`NOT` over a predicate that is an operand** is emitted in the prefix form,
with the AST digest that follows from it; see the paragraph above. The tree
is unchanged.

`BETWEEN SYMMETRIC` and the `IS` predicates were parsed only in part before
(no complete tree), so their nodes replace nothing a consumer could rely on.
`IGNORE` and `RESPECT` as labels without `AS` are rejected, as described under
"Keywords".

## Not covered

- **Semantic checks.** The parser accepts what the server's raw parser
  accepts. Parse analysis and execution still refuse, for example, a null
  treatment on a function that is not a window function with that support,
  `ON CONFLICT ... DO SELECT` without `RETURNING`, an unknown option of
  `REPACK`, `CHECKPOINT` or `WAIT FOR LSN`, a malformed LSN, `FORCE_ARRAY`
  without `FORMAT json`, and `standard_conforming_strings = off`.
- **Option names that are validated.** `VACUUM`, `ANALYZE` and the
  parenthesized `COPY` option list accept the option names the server
  documents (now including `FORCE_ARRAY`), not any name as the server's
  grammar does: `COPY t TO STDOUT (json)` and `ANALYZE (anything) t` pass the
  server's parser and fail when the statement runs; the parser refuses them.
  The old-style `COPY` option list reads `BINARY`, `CSV`, `JSON`, `HEADER`,
  `DELIMITER` and `NULL`; its other options (`QUOTE`, `ESCAPE`, `FORCE
  QUOTE`, ...) are not read. This is unchanged.
- **`COPY ( query )`** takes a `SELECT`, `VALUES` or `TABLE` query. A
  data-modifying statement in the parentheses (`INSERT`, `UPDATE`, `DELETE`,
  `MERGE` with `RETURNING`) is not read. Unchanged; 19 only mentions `MERGE`
  in a comment of this rule.
- **Other forms of the statements parsed for the first time.**
  `ALTER DATABASE` reads `RENAME TO`, `OWNER TO`, `SET TABLESPACE` and
  `SET`/`RESET` of a setting; its option list (`CONNECTION LIMIT`,
  `ALLOW_CONNECTIONS`, ...) and `REFRESH COLLATION VERSION` are not read.
  `ALTER DATABASE` and `ALTER ROLE` do not read `SET TRANSACTION ...` and
  `SET SESSION CHARACTERISTICS ...`.
- **`SET [LOCAL | SESSION]` with the other special forms.**
  `SET LOCAL SESSION AUTHORIZATION`, `SET SESSION SESSION AUTHORIZATION`,
  `SET LOCAL NAMES`, `SET LOCAL SCHEMA` and `SET name FROM CURRENT` are not
  read. Unchanged.
- **`SET NAMES` and `SET SCHEMA`** still take a bare word or `NULL` where the
  server requires a string constant: `SET NAMES utf8`, `SET SCHEMA public`
  and `SET SCHEMA NULL` are accepted. Unchanged. (`DEFAULT` is valid for
  `SET NAMES` only, on the server and here.)
- **`U&'...'` strings** are not read as the value of a setting, in `SET x =
  U&'a'`, in `SET ROLE` and `SET SESSION AUTHORIZATION`, in the `SET` clause
  of `ALTER SYSTEM`, `ALTER ROLE`, `ALTER DATABASE`, `CREATE FUNCTION` and
  `ALTER FUNCTION`, nor as the string of an interval zone (`SET TIME ZONE
  INTERVAL U&'1' HOUR`) or as an option value of `VACUUM`, `EXPLAIN` and
  `COPY`. `SET TIME ZONE`, `SET NAMES` and `SET SCHEMA` read them. Unchanged
  where the statement was parsed before.
- **Two cases accepted that the server rejects**, found while checking this
  work and left as they were. A function named by a keyword that cannot be a
  function name without quotes (`time`, `timestamp`, `interval`, `int`,
  `coalesce`, ...) is accepted with an argument list in `ALTER` and `DROP
  FUNCTION`, `PROCEDURE` and `ROUTINE`: `ALTER ROUTINE time() IMMUTABLE`.
  And a trailing `LIKE`, `ILIKE` or `SIMILAR` after a predicate that ends in
  an operand is read as a column label: `SELECT 1 BETWEEN 1 AND 2 LIKE`,
  `SELECT 'a' LIKE 'b' LIKE`. The server reads the word as the operator and
  reports a syntax error; after any other expression (`SELECT 1 LIKE`) the
  word is a label there too.
- **String constants over several lines** (`'a'` newline `'b'` as one
  constant) are not joined, in the new statements as elsewhere.
- **Execution.** The local engine and the parameterizer refuse the new
  statements, clauses and predicates.

## The automated gate stays on PostgreSQL 18

`make test-pg-compat` and `make pg-compat` compare the parser with
[`libpg_query`](https://github.com/pganalyze/libpg_query), which embeds the
PostgreSQL parser. `libpg_query` has no PostgreSQL 19 branch yet, so the gate
keeps its pins (`17-latest` as the previous release, `18-latest` as the
target) and the committed PostgreSQL 18 baseline
([`postgresql-18.md`](postgresql-18.md)). The 19 grammar is covered by
`tests/test_pg19_grammar.cpp` instead, whose cases were checked one by one on
a 19.0 server.

The PostgreSQL 18 regression corpus contains no statement that 19 rejects and
this parser used to read (no `ignore` or `respect` as a bare label, for
example), so the baseline moved only forward with this work: 337 statements
became full parses and none changed the other way. They are the publication
and subscription statements, `ALTER SYSTEM`, `ALTER DATABASE ... SET`,
`BETWEEN SYMMETRIC`, the `IS` predicates above, `SET XML OPTION` and
`SET LOCAL TIME ZONE`.

When `libpg_query` publishes a `19-latest` branch:

1. In `tests/pg_compat/upstream_pins.json`, move the `target` entry to
   `previous` and pin `target` to the `19-latest` commit (branch, commit,
   `pg_version`, `pg_version_num`, and the SHA-256 of the PostgreSQL source
   archive). This is the file that selects the versions.
2. The version numbers also appear in `scripts/pg_compat/run_compat.py`
   (`ROLE_MAJOR`, which names the runner binaries, and the path of the
   generated report), in the `test-pg-compat` target of the `Makefile`
   (`pg_compat-18`), and in the witness lists `tests/pg_compat/witnesses.sql`
   and `witnesses.json`.
3. Map the two new parse nodes in `tools/pg_compat/statement_type_map.cpp`:
   `WaitStmt` to `StmtType::WAIT`, and `RepackStmt` to `StmtType::REPACK` or
   `StmtType::CLUSTER` by its `command` field (the 19 grammar has no
   `ClusterStmt` any more).
4. Run `make pg-compat-refresh` and review the new baseline and the
   18-to-19 delta in the generated report.
