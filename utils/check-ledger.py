#!/usr/bin/env python3
"""Checks src/Verification/LEDGER.csv, which says how each source file is verified.

Fails if a file is missing from it or no longer exists, if a trusted file contains
logic, if a proved file is not generated, or if a tested file makes requests or does
not name a test that exists. Prints the totals. With --add, adds missing files, as
Trusted if they contain no logic and otherwise as Todo.

Also fails if anything is worse than BASELINE.json, which has the group of each file and
how many proofs, scenarios, recorded runs and tests there are. With --tighten, raises the
baseline to what there is now, and refuses to lower it. With --at-least NAME COUNT, only
checks one count, for the scripts that count proofs and runs, and --tighten NAME COUNT
raises it.
"""
import collections
import csv
import hashlib
import json
import pathlib
import re
import subprocess
import sys

SRC = pathlib.Path(__file__).resolve().parent.parent / "src"
LEDGER = SRC / "Verification" / "LEDGER.csv"
FAULTS = SRC / "Verification" / "FAULTS.csv"
BASELINE = SRC / "Verification" / "BASELINE.json"

# From weak to strong. Trusted is apart, as it is only for files with nothing to verify.
STRENGTH = {"Todo": 0, "Tested": 1, "Modelled": 2, "Proved": 3}
# The groups of which every file must have been tried with faults. A Proved file is generated, so run-verification.sh --check
# notices any change to it.
FAULTY = ("Modelled", "Tested")
GROUPS = ("Proved", "Modelled", "Tested", "Trusted", "Todo")
FIELDS = ["file", "group", "phase", "test"]

# Anything that decides or computes. Deliberately broad: a false alarm costs a look.
LOGIC = re.compile(
    r"\b(if|while|for|foreach|switch|catch|await|is|when)\b|\?\?|&&|\|\||[=!<>]= |"
    r" [-+*/%<>] | \? .*:|^\s*\? |\?[.\[]|(?<!\w)!(?=[\w(])|\.(Where|First\w*|Single\w*|Last\w*|OrderBy\w*|ThenBy\w*|Any|All|"
    r"Skip\w*|Take\w*|GroupBy|Aggregate|SelectMany|Contains\w*|StartsWith|Substring|Split)\(")

# Tested files make no requests, so must not wait for anything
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


def static_counts():
    """The counts that can be made without running anything. The others are made by the scripts that run them."""
    listed = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "*.cs"],
        cwd=SRC, capture_output=True, text=True, check=True).stdout.split("\n")
    text = "\n".join("\n".join(code(f)) for f in listed if ".Tests/" in f and (SRC / f).exists())
    specs = SRC / "Verification"
    return {
        "scenarios": sum("\\* Expect: " in f.read_text() for f in (specs / "tla").glob("*.cfg")),
        "invariants": sum(len(re.findall(r"^\s*(?:INVARIANTS?|PROPERT(?:Y|IES))\s+(.*)$", f.read_text(), re.M))
                          for f in (specs / "tla").glob("*.cfg")),
        "theorems": sum(len(re.findall(r"^\s*(?:ghost |twostate )*(?:lemma|method)\b", f.read_text(), re.M))
                        for f in specs.glob("*.dfy")),
        "tests": len(re.findall(r"\[TestMethod\]", text)) - len(re.findall(r"\[Ignore\b", text)),
        "testCases": len(re.findall(r"\[DataRow\(", text)),
    }


def looser(old, new):
    """What is worse in one baseline than in another."""
    errors = [f"{name} fell from {count} to {new['counts'].get(name, 0)}"
              for name, count in old["counts"].items() if new["counts"].get(name, 0) < count]
    todo = [sum(g == "Todo" for g in b["files"].values()) for b in (old, new)]
    if todo[1] > todo[0]:
        errors.append(f"Todo files rose from {todo[0]} to {todo[1]}")
    for f, group in new["files"].items():
        before = old["files"].get(f)
        if before is None:
            if group == "Todo":
                errors.append(f"{f}: a new file cannot start as Todo")
        elif group == "Trusted" or before == "Trusted":
            # The ledger check refuses Trusted files with logic, but what it saw as logic must stay so
            if group == "Trusted" and before not in ("Trusted", "Todo") or group == "Todo":
                errors.append(f"{f}: went from {before} to {group}")
        elif STRENGTH.get(group, -1) < STRENGTH[before]:
            errors.append(f"{f}: went from {before} to {group}, which is weaker")
    return errors


def committed_baselines():
    """Every version of the baseline that git has, so that it cannot be loosened by editing it."""
    path = "src/Verification/BASELINE.json"
    git = lambda *a: subprocess.run(["git", *a], cwd=SRC.parent, capture_output=True, text=True)
    for commit in git("log", "--format=%H", "--", path).stdout.split():
        shown = git("show", f"{commit}:{path}")
        if shown.returncode == 0:
            yield json.loads(shown.stdout)


def check_baseline(groups, named):
    if not BASELINE.exists():
        now = {"counts": {**static_counts(), **named}, "files": groups}
        if "--tighten" not in sys.argv:
            return ["there is no baseline. Make it with utils/check-ledger.py --tighten"]
    else:
        baseline = json.loads(BASELINE.read_text())
        now = {"counts": {**baseline["counts"], **static_counts(), **named}, "files": groups}
        errors = looser(baseline, now)
        # Otherwise renaming a file would lose its group
        allowed = sys.argv[sys.argv.index("--removed") + 1].split(",") if "--removed" in sys.argv else []
        errors += [f"{f}: was {g}, and is gone. If it was not renamed, use --tighten --removed {f}"
                   for f, g in baseline["files"].items() if f not in groups and g not in ("Trusted", "Todo") and f not in allowed]
        for old in committed_baselines():
            errors += [f"the baseline was loosened: {e}" for e in looser(old, baseline)]
        if errors:
            return errors
    if "--tighten" in sys.argv:
        BASELINE.write_text(json.dumps(now, indent=1, sort_keys=True) + "\n")
    return []


def fault_errors(rows):
    """Files whose tests have not been tried with faults since the file changed, or did not notice some."""
    with FAULTS.open(newline="") as file:
        tried = {row["file"]: row for row in csv.DictReader(file)}
    for f, row in rows.items():
        if row["group"] in FAULTY:
            version = hashlib.sha256((SRC / f).read_bytes()).hexdigest()[:12]
            if f not in tried or tried[f]["version"] != version:
                yield f"{f}: changed since faults were tried. Use utils/run-faults.py --record {f}"
            elif tried[f]["missed"] != "0":
                yield f"{f}: {tried[f]['missed']} faults are not noticed"


def phase(path):
    if "IsolatedGetItemService" in path or "DefaultItemImageStore" in path:
        return "1"
    if "Storage.Services.DynamoDB" in path:
        return "3"
    return PHASES.get(path.split("/")[0], "6")


def main():
    if "--at-least" in sys.argv:
        name, count = sys.argv[sys.argv.index("--at-least") + 1:][:2]
        least = json.loads(BASELINE.read_text())["counts"].get(name, 0)
        if int(count) < least:
            print(f"{name}: {count}, which is fewer than the {least} in BASELINE.json", file=sys.stderr)
            return 1
        return 0
    given = sys.argv[sys.argv.index("--tighten") + 1:] if "--tighten" in sys.argv else []
    given = given[:next((i for i, a in enumerate(given) if a.startswith("--")), len(given))]
    named = {name: int(count) for name, count in zip(given[::2], given[1::2])}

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

    groups = {f: rows[f]["group"] for f in files if f in rows}
    errors += fault_errors({f: r for f, r in rows.items() if f in files})
    if not errors or "--tighten" not in sys.argv:
        errors += check_baseline(groups, named)

    total = sum(totals.values())
    for group in GROUPS:
        count = sum(g == group for g in groups.values())
        print(f"{group:<9}{count:>5} files {totals[group]:>6} lines {100 * totals[group] / total:5.1f}%")
    if errors:
        print("\n".join(errors), file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
