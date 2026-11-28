#!/usr/bin/env python3
"""Regenerate crates/server/src/analyzed_workload/snowflake_builtin_functions.txt (#272).

The list holds the Snowflake built-in functions whose unqualified call the
Physical binding accepts as reading only its arguments. It is every built-in
`SHOW FUNCTIONS` reports, kept only when Snowflake's function reference
(https://docs.snowflake.com/en/sql-reference/functions-all) files it under
argument-only categories, so a function that reads an object named in a
string (`GET_DDL`), a stage, the account or the session, or calls a model,
leaves no binding.

Usage: scripts/snowflake-builtin-functions.py [--connection NAME]
Needs the Snowflake CLI (`snow`) with a working connection. Read-only.
"""

import argparse
import html
import json
import re
import subprocess
import urllib.request
from datetime import date
from pathlib import Path

OUT = (
    Path(__file__).resolve().parent.parent
    / "crates/server/src/analyzed_workload/snowflake_builtin_functions.txt"
)
REFERENCE = "https://docs.snowflake.com/en/sql-reference/functions-all"

# Categories whose functions read only their arguments. Data generation and
# encryption are not among them: their random sources are admitted only as
# Volatile evaluation's (`RANDOM_SOURCES`).
ARGUMENT_ONLY = {
    "Aggregate functions",
    "Bitwise expression functions",
    "Conditional expression functions",
    "Conversion functions",
    "Date & time functions",
    "Geospatial functions",
    "Hash functions",
    "IPADDRESS functions",
    "Numeric functions",
    "Period functions",
    "Semi-structured and structured data functions",
    "String & binary functions",
    "String functions (regular expressions)",
    "Vector functions",
    "Window function syntax and usage",
    "Window functions",
}

# Context functions that read only the clock: Volatile evaluation's
# (`sql_norm::VOLATILE_FUNCTIONS`).
CLOCK = {
    "CURRENT_DATE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "GETDATE",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "SYSDATE",
    "SYSTIMESTAMP",
}

# Random sources the Volatile check gates (`sql_norm::VOLATILE_FUNCTIONS`):
# a submit that does not tolerate nondeterminism builds.
RANDOM_SOURCES = {
    "NORMAL",
    "RANDOM",
    "RANDSTR",
    "SEQ1",
    "SEQ2",
    "SEQ4",
    "SEQ8",
    "UNIFORM",
    "UUID_STRING",
    "ZIPF",
}

# Argument-only categories, refused by name: the week functions follow the
# WEEK_START and WEEK_OF_YEAR_POLICY session parameters ("Calendar weeks and
# weekdays"; the ISO ones disregard them). A week date part of DATE_TRUNC,
# DATE_PART, LAST_DAY, DATEDIFF and EXTRACT is refused by the binder.
REFUSED = {
    "DAYOFWEEK",
    "WEEK",
    "WEEKOFYEAR",
    "YEAROFWEEK",
    # Calls a model, though the reference files it as a string function.
    "PROMPT",
}
# Cortex AI functions call a model, whatever category the reference files
# them under.
REFUSED_PREFIXES = ("AI_",)

# Built-ins SHOW FUNCTIONS omits, each called on Snowflake to confirm it.
OMITTED = {"COLLATE", "COLLATION", "GROUPING"}

IDENTIFIER = re.compile(r"[A-Z_][A-Z0-9_$]*")


def builtins(connection):
    out = subprocess.run(
        [
            "snow", "sql", "-c", connection, "--format", "json", "-q",
            "SHOW FUNCTIONS IN SCHEMA INFORMATION_SCHEMA; "
            "SELECT DISTINCT \"name\" AS NAME FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) "
            "WHERE \"is_builtin\" = 'Y'; SELECT CURRENT_VERSION() AS V;",
        ],
        check=True, capture_output=True, text=True,
    ).stdout
    results = json.loads(out)
    names = {r["NAME"] for r in results[1]}
    return {n for n in names if IDENTIFIER.fullmatch(n)} | OMITTED, results[2][0]["V"]


def categories(names):
    """Each built-in in `names` as Snowflake's reference files it: an entry
    may list several names (`TO_CHAR , TO_VARCHAR`, `HOUR / MINUTE / SECOND`)
    or a family (`YEAR* / DAY*`, `TO_TIMESTAMP_*`)."""
    page = urllib.request.urlopen(REFERENCE).read().decode("utf8")
    filed = {}
    for row in re.findall(r"<tr[^>]*>(.*?)</tr>", page, re.S):
        cells = [
            html.unescape(re.sub("<[^>]+>", "", c)).strip()
            for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", row, re.S)
        ]
        if len(cells) != 3 or not cells[2] or cells[0] == "Function Name":
            continue
        # A function of a SNOWFLAKE schema (`TRANSLATE (SNOWFLAKE.CORTEX)`,
        # `AVG (system data metric function)`) is not the built-in.
        if re.search(r"\(SNOWFLAKE\.|data metric function\)", cells[0]):
            continue
        entry = re.sub(r"\s*(\(.*|—.*)$", "", cells[0])
        filed_under = {c.strip() for c in re.split(r"\s*,\s*", cells[2])}
        for name in re.split(r"\s*[,/]\s*", entry):
            name = name.strip().upper()
            if IDENTIFIER.fullmatch(name):
                matched = [name]
            elif re.fullmatch(r"[A-Z_][A-Z0-9_$]*\*.*", name):
                prefix = name[: name.index("*")]
                matched = [n for n in names if n.startswith(prefix)]
            else:
                continue
            for n in matched:
                filed.setdefault(n, set()).update(filed_under)
    return filed


def accepted(name, filed):
    """Kept only on evidence: a clock or Volatile-gated random source, or a
    name the reference files under argument-only categories alone. An
    unfiled name is refused."""
    if name in CLOCK or name in RANDOM_SOURCES:
        return True
    if name in REFUSED or name.startswith(REFUSED_PREFIXES):
        return False
    categories = filed.get(name)
    return bool(categories) and categories <= ARGUMENT_ONLY


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--connection", default="dev")
    args = parser.parse_args()
    names, version = builtins(args.connection)
    filed = categories(names)
    kept = sorted(n for n in names if accepted(n, filed))
    header = f"""\
# Snowflake built-in functions whose unqualified call reads only its
# arguments (#272). Generated {date.today()} from Snowflake {version} by
# scripts/snowflake-builtin-functions.py: each built-in SHOW FUNCTIONS
# reports (plus {", ".join(sorted(OMITTED))}, which it omits), kept when
# Snowflake's function reference files it only under argument-only
# categories, or it is a clock function or a Volatile-gated random source.
# An unfiled built-in, a week function and any other is refused.
# Snowflake refuses a user function named as a built-in, and a built-in
# wins over a same-named function in the search path, so an unqualified
# call of a listed name is that built-in. A name missing here counts as a
# user function: the workload has no Physical binding and is not copied.
"""
    OUT.write_text(header + "\n".join(kept) + "\n")
    print(f"{len(kept)} of {len(names)} built-ins kept -> {OUT}")


if __name__ == "__main__":
    main()
