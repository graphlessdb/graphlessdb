#!/usr/bin/env python3
"""Checks src/Verification/LEDGER.csv, which says how each source file is verified.

Fails if a file is missing from it or no longer exists, if a trusted file contains
logic, if a proved file is not generated, or if a tested file makes requests or does
not name a test that exists. Prints the totals. With --add, adds missing files, as
Trusted if they contain no logic and otherwise as Todo.
"""
import collections
import csv
import pathlib
import re
import subprocess
import sys

SRC = pathlib.Path(__file__).resolve().parent.parent / "src"
LEDGER = SRC / "Verification" / "LEDGER.csv"
GROUPS = ("Proved", "Modelled", "Tested", "Trusted", "Todo")
FIELDS = ["file", "group", "phase", "test"]

# Anything that decides or computes. Deliberately broad: a false alarm costs a look.
LOGIC = re.compile(
    r"\b(if|while|for|foreach|switch|catch|await|is|when)\b|\?\?|&&|\|\||[=!<>]= |"
    r" [-+*/%<>] | \? .*:|\.(Where|First\w*|Single\w*|Last\w*|OrderBy\w*|ThenBy\w*|Any|All|"
    r"Skip\w*|Take\w*|GroupBy|Aggregate|SelectMany|Contains\w*|StartsWith|Substring|Split)\(")

# Tested files only convert between formats, so must not wait for anything
REQUEST = re.compile(r"\b(async|await|Task)\b")

# The phase of PLAN.md that will verify each project
PHASES = {
    "GraphlessDB.Storage.DynamoDB": "2",
    "GraphlessDB.Storage": "3",
    "GraphlessDB.Storage.InMemory": "3",
    "GraphlessDB.Storage.FileBased": "3",
    "GraphlessDB.Domain": "4",
    "GraphlessDB.Query": "5",
}


def code(path):
    text = (SRC / path).read_text(encoding="utf-8-sig")
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    text = re.sub(r"//.*", "", text)
    text = re.sub(r'"(\\.|[^"\\\n])*"', '""', text)
    return [line for line in text.splitlines() if line.strip()]


def has_logic(lines):
    return any(LOGIC.search(line) for line in lines)


def test_error(path, test, lines):
    """What is wrong with a tested file, whose test is given as path#Class.Method, with + between several."""
    if any(REQUEST.search(line) for line in lines):
        return "tested, but makes requests"
    if not test:
        return "tested, but names no test"
    for name in test.split("+"):
        file, _, method = name.partition("#")
        source = SRC / file
        if ".Tests/" not in file or not source.is_file():
            return f"no such test file '{file}'"
        text = "\n".join(code(file))
        if not re.search(rf"\[TestMethod\](\s*\[[^\n]*\])*\s*public (async Task|void) {re.escape(method)}\(", text) or not method:
            return f"no test '{method}' in {file}"
        if re.search(rf"\[Ignore[^\n]*\](\s*\[[^\n]*\])*\s*public (async Task|void) {re.escape(method)}\(", text):
            return f"test '{method}' is ignored"
    return None


def phase(path):
    if "IsolatedGetItemService" in path or "DefaultItemImageStore" in path:
        return "1"
    if "Storage.Services.DynamoDB" in path:
        return "3"
    return PHASES.get(path.split("/")[0], "6")


def main():
    listed = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "*.cs"],
        cwd=SRC, capture_output=True, text=True, check=True).stdout.split("\n")
    files = sorted({f for f in listed if f and ".Tests/" not in f and (SRC / f).exists()})

    rows = {}
    if LEDGER.exists():
        with LEDGER.open(newline="") as file:
            rows = {row["file"]: row for row in csv.DictReader(file)}

    if "--add" in sys.argv:
        rows = {f: r for f, r in rows.items() if f in files}
        for f in files:
            if f not in rows:
                generated = f.startswith("GraphlessDB.Verified/Generated/")
                group = "Proved" if generated else "Todo" if has_logic(code(f)) else "Trusted"
                rows[f] = {"file": f, "group": group, "phase": phase(f) if group == "Todo" else "", "test": ""}
        with LEDGER.open("w", newline="") as file:
            writer = csv.DictWriter(file, FIELDS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows[f] for f in sorted(rows))

    errors = [f"{f}: in the ledger, but does not exist" for f in rows if f not in files]
    totals = collections.Counter()
    for f in files:
        if f not in rows:
            errors.append(f"{f}: not in the ledger. Add it with utils/check-ledger.py --add")
            continue
        group, lines = rows[f]["group"], code(f)
        if group == "Proved":
            # Count what was written, as the generated C# is mostly boilerplate
            header = (SRC / f).read_text(encoding="utf-8-sig").splitlines()[1]
            for source in re.findall(r"\w+\.dfy", header):
                totals[group] += len(code(pathlib.Path("Verification") / source))
        else:
            totals[group] += len(lines)
        if group not in GROUPS:
            errors.append(f"{f}: unknown group '{group}'")
        if group == "Trusted" and has_logic(lines):
            errors.append(f"{f}: trusted, but contains logic")
        if group == "Tested":
            error = test_error(f, rows[f]["test"], lines)
            if error:
                errors.append(f"{f}: {error}")
        elif rows[f]["test"]:
            errors.append(f"{f}: only tested files name a test")
        if (group == "Proved") != f.startswith("GraphlessDB.Verified/Generated/"):
            errors.append(f"{f}: only generated files are proved")
        if (group == "Todo") != bool(rows[f]["phase"]):
            errors.append(f"{f}: Todo files, and only those, need a phase")

    total = sum(totals.values())
    for group in GROUPS:
        print(f"{group:<9}{totals[group]:>7} lines {100 * totals[group] / total:5.1f}%")
    print("\n".join(errors), file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
