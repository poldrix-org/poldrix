"""Eventhouse (RisingWave) errors: what went wrong, not the bug-report link a panic ends with."""
from app.realtime import rw_error

PANIC = """db error: ERROR: Failed to run the query

Caused by these errors (recent errors listed first):
  1: Expr error
  2: Panicked when processing: not yet implemented: TZH in to_char
This is a bug. We would appreciate a bug report at:
  https://github.com/risingwavelabs/risingwave/issues/new?labels=type%2Fbug&template=bug_report.yml
"""


def test_a_panic_says_what_panicked():
    msg = rw_error(PANIC)
    assert "not yet implemented: TZH in to_char" in msg and "github.com" not in msg and "RisingWave bug" in msg


def test_other_errors_give_their_last_cause():
    assert rw_error("db error: ERROR: Failed to run the query\n\nCaused by these errors (recent errors listed first):\n"
                    "  1: Failed to bind expression: x\n  2: Item not found: Invalid column: x\n") == "2: Item not found: Invalid column: x"
    assert rw_error('relation "t" does not exist') == 'relation "t" does not exist'
    assert rw_error("  ") == ""


def test_syntax_error_strips_line_pointer_and_caret():
    err = ("db error: ERROR: Failed to run the query\n\n"
           "Caused by these errors (recent errors listed first):\n"
           "  1: sql parser error: Expected end of statement, found: SELECT\n"
           "LINE 1: SELECT 1 SELECT 2\n"
           "                 ^\n")
    assert rw_error(err) == "1: sql parser error: Expected end of statement, found: SELECT"
    assert rw_error("syntax error at or near \"FROM\"\n^\n") == 'syntax error at or near "FROM"'
