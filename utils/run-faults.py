#!/usr/bin/env python3
"""Puts deliberate faults in the C#, on every branch, and says which of them no test notices.

    utils/run-faults.py [--phase N | --group G | FILE...] [--all-tests] [--jobs N] [--record]

Works on a copy of src. A file that the ledger says is Tested must be checked by the tests that it names, and any other by
all of the tests, except those that need DynamoDB Local. --record writes the totals to src/Verification/FAULTS.csv.
A fault that changes nothing that can be seen is listed in utils/faults/harmless.csv, with the reason.
"""
import argparse
import collections
import concurrent.futures
import csv
import hashlib
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC, HERE = ROOT / "src", ROOT / "utils" / "faults"
RECORD, HARMLESS = SRC / "Verification" / "FAULTS.csv", HERE / "harmless.csv"
PROJECTS = ["Core", "Domain", "Storage", "Query", "Analyzers", "", "Storage.DynamoDB"]
# These only record what happens, for TLC to check, or need a server
EXCLUDED = "!TraceTests+!DynamoDBLocal"


def rows(path):
    with path.open(newline="") as file:
        return list(csv.DictReader(file))


def digest(file):
    return hashlib.sha256((SRC / file).read_bytes()).hexdigest()[:12]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("files", nargs="*")
    parser.add_argument("--phase")
    parser.add_argument("--group")
    parser.add_argument("--all-tests", action="store_true")
    parser.add_argument("--tests", default="", help="full names of tests to use instead, with + between them")
    parser.add_argument("--projects", default=",".join(PROJECTS))
    parser.add_argument("--jobs", type=int, default=6)
    parser.add_argument("--record", action="store_true")
    args = parser.parse_args()
    ledger = {r["file"]: r for r in rows(SRC / "Verification" / "LEDGER.csv")}
    files = [f for f in ledger if (args.phase and ledger[f]["phase"] == args.phase) or (args.group and ledger[f]["group"] == args.group)
             or any(f == a or f.endswith("/" + a) for a in args.files)]
    if not files:
        parser.error("no such files in the ledger")

    names = args.tests or EXCLUDED
    projects = [f"GraphlessDB.{p}.Tests" if p else "GraphlessDB.Tests" for p in args.projects.split(",")]
    tested = {f: [t.partition("#") for t in ledger[f]["test"].split("+")] for f in files if ledger[f]["test"]}
    if not args.all_tests and not args.tests and len(tested) == len(files):
        named = {(p.split("/")[0], f".{pathlib.PurePath(p).name.split('.')[0]}.{m}") for tests in tested.values() for p, _, m in tests}
        projects, names = sorted({p for p, _ in named}), "+".join(sorted("~" + n for _, n in named))

    with tempfile.TemporaryDirectory(prefix="faults") as made:
        made = os.path.realpath(made)
        copy = pathlib.Path(made) / "src"
        subprocess.run(["rsync", "-a", "--exclude", "TestResults", "--exclude", "bin", "--exclude", "obj", f"{SRC}/", f"{copy}/"], check=True)
        # The projects import it
        subprocess.run(["rsync", "-a", "--exclude", ".git", f"{ROOT}/guardrails", f"{copy.parent}/"], check=True)
        for f in ("global.json", ".editorconfig", "REFERENCES.csv", "EXCEPTIONS.csv"):
            if (ROOT / f).exists():
                (copy.parent / f).write_bytes((ROOT / f).read_bytes())
        quiet = dict(stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        tool = pathlib.Path(made) / "tool"
        built = subprocess.run(["dotnet", "build", str(HERE), "-v", "q", "--nologo", "-o", str(tool)], **quiet)
        restored = subprocess.run(["dotnet", "restore", str(copy / "GraphlessDB.sln"), "-v", "q"], **quiet)
        if built.returncode or restored.returncode:
            sys.exit(built.stdout + restored.stdout)
        start = time.time()
        added = subprocess.run(["dotnet", str(tool / "faults.dll"), "add", str(copy), *files], **quiet)
        print(added.stdout.strip(), f"({time.time() - start:.0f}s)", flush=True)
        if added.returncode:
            return 1

        faults = {f["Id"]: f for f in json.loads((copy / "faults.json").read_text())}
        noticed, reached = {}, collections.Counter()
        for project in projects:
            left = [i for i in faults if not noticed.get(i)]
            if left:
                noticed.update(run(tool, copy, project, names, faults, left, reached, args.jobs))
        return report(files, faults, noticed, reached, args, tested if projects and names.startswith("~") else None)


def start(tool, copy, project, *arguments, fault=None, output=subprocess.PIPE):
    folder = copy / project / "bin" / "Debug"
    dll = next(folder.glob(f"*/{project}.dll"))
    environment = {k: v for k, v in os.environ.items() if k != "GRAPHLESSDB_DYNAMODB_ENDPOINT"}
    if fault is not None:
        environment["GRAPHLESSDB_FAULT"] = str(fault)
    return subprocess.run(
        ["dotnet", "exec", "--runtimeconfig", str(dll.with_suffix(".runtimeconfig.json")), "--depsfile", str(dll.with_suffix(".deps.json")),
         str(tool / "faults.dll"), arguments[0], str(dll), *map(str, arguments[1:])],
        stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT, text=True, env=environment)


def run(tool, copy, project, names, faults, left, reached, jobs):
    begun = time.time()
    reach = copy / f"{project}.reach.json"
    result = start(tool, copy, project, "reach", reach, names)
    print(f"{project}: {result.stdout.strip()} ({time.time() - begun:.0f}s)", flush=True)
    # A test that fails anyway notices nothing, so its faults would seem to be missed
    if result.returncode or "fails without a fault" in result.stdout:
        sys.exit(1)
    tests = json.loads(reach.read_text())
    hits = {i for t in tests for i in t["Faults"]}
    reached.update(hits)
    cost = lambda i: min([t["Milliseconds"] for t in tests if i in t["Faults"]], default=0)
    todo = sorted((i for i in left if i in hits and not faults[i]["IsStatic"]), key=cost)
    # What is made once for a process needs a new one for each fault
    alone = [i for i in left if faults[i]["IsStatic"]]
    found = {}

    def shard(ids, n, fault=None):
        ids, output = list(ids), copy / f"{project}.{n}.out"
        while ids:
            output.write_text("")
            start(tool, copy, project, "run", reach, output, *ids, fault=fault, output=subprocess.DEVNULL)
            lines = [line.split("\t") for line in output.read_text().splitlines()]
            for i, test in lines:
                found[int(i)] = test
            if len(lines) == 0:
                # It ended the process, which would be noticed
                found[ids[0]] = "the process ended"
                ids = ids[1:]
            ids = [i for i in ids if i not in found]

    size = 25
    chunks = [todo[i:i + size] for i in range(0, len(todo), size)]
    with concurrent.futures.ThreadPoolExecutor(jobs) as pool:
        work = [pool.submit(shard, c, n) for n, c in enumerate(chunks)] + [pool.submit(shard, [i], f"s{i}", i) for i in alone]
        for w in work:
            w.result()
    print(f"  {sum(bool(v) for v in found.values())} of {len(found)} noticed ({time.time() - begun:.0f}s)", flush=True)
    return found


def report(files, faults, noticed, reached, args, named):
    # The code of a fault is cut off if it is long
    harmless = [(r["file"], r["kind"], r["code"]) for r in rows(HARMLESS)] if HARMLESS.exists() else []
    is_harmless = lambda f: any((file, kind) == (f["File"], f["Kind"]) and (code == f["Code"] or len(f["Code"]) >= 100 and code.startswith(f["Code"])) for file, kind, code in harmless)
    totals = {f: collections.Counter() for f in files}
    missed = []
    for i, f in faults.items():
        kind = "caught" if noticed.get(i) else "harmless" if is_harmless(f) else "missed"
        totals[f["File"]][kind] += 1
        if kind == "missed":
            missed.append(f"{f['File']}:{f['Line']}: {f['Kind']}: {f['Code']}{'' if reached[i] or f['IsStatic'] else ' (not reached)'}")
    print("\n".join(sorted(missed)))
    total = sum(totals.values(), collections.Counter())
    print(f"{len(faults)} faults in {len(files)} files: {total['caught']} caught, {total['harmless']} harmless, {total['missed']} missed")
    if args.record:
        old = {r["file"]: r for r in rows(RECORD)} if RECORD.exists() else {}
        for f in files:
            t = totals[f]
            old[f] = {"file": f, "version": digest(f), "caught": t["caught"], "harmless": t["harmless"], "missed": t["missed"]}
        with RECORD.open("w", newline="") as file:
            writer = csv.DictWriter(file, ["file", "version", "caught", "harmless", "missed"], lineterminator="\n")
            writer.writeheader()
            writer.writerows(old[f] for f in sorted(old))
    return 1 if missed else 0


if __name__ == "__main__":
    sys.exit(main())
