#!/usr/bin/env python3
"""Shows that check-ledger.py fails if verification is weakened, by trying it on a copy of the repository."""
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
LEDGER, BASELINE = "src/Verification/LEDGER.csv", "src/Verification/BASELINE.json"


def main():
    failed = 0
    with tempfile.TemporaryDirectory() as made:
        copy = pathlib.Path(made) / "copy"
        listed = subprocess.run(["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "src", "utils"],
                                cwd=ROOT, capture_output=True, text=True, check=True).stdout.split("\0")
        for f in listed:
            if f and (ROOT / f).is_file():
                (copy / f).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy(ROOT / f, copy / f)
        git = ["git", "-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"]
        for args in (["init", "-q"], ["add", "-A"], ["commit", "-q", "-m", "start"]):
            subprocess.run([*git, *args], cwd=copy, check=True)

        rows = dict(re.findall(r"^([^,\n]+),(\w+),", (copy / LEDGER).read_text(), re.M))
        trusted = next(f for f, g in rows.items() if g == "Trusted")
        modelled, tested = (next(f for f, g in rows.items() if g == wanted) for wanted in ("Modelled", "Tested"))
        named = re.search(rf"^{re.escape(tested)},Tested,,(.*)$", (copy / LEDGER).read_text(), re.M).group(1)
        test = "src/" + named.split("#")[0]
        scenario = next(iter(sorted((copy / "src/Verification/tla").glob("*.cfg")))).relative_to(copy)

        def ledger(file, group, phase="", test=""):
            return lambda: replace(LEDGER, rf"^{re.escape(file)},.*$", f"{file},{group},{phase},{test}")

        def replace(path, pattern, to):
            text = (copy / path).read_text(encoding="utf-8-sig")
            changed = re.sub(pattern, lambda _: to, text, count=1, flags=re.M)
            assert text != changed, path
            (copy / path).write_text(changed)

        def loosen():
            baseline = json.loads((copy / BASELINE).read_text())
            baseline["counts"]["proofs"] -= 1
            (copy / BASELINE).write_text(json.dumps(baseline))

        def new_file(group, phase):
            (copy / "src/GraphlessDB.Core/New.cs").write_text("class New { bool A(int a) => a == 1; }\n")
            with (copy / LEDGER).open("a") as file:
                file.write(f"GraphlessDB.Core/New.cs,{group},{phase},\n")

        def rename():
            (copy / "src" / modelled).rename(copy / "src/GraphlessDB.Core/Renamed.cs")
            replace(LEDGER, rf"^{re.escape(modelled)},.*$", f"GraphlessDB.Core/Renamed.cs,Tested,,{named}")

        proofs = json.loads((copy / BASELINE).read_text())["counts"]["proofs"]
        runs = json.loads((copy / BASELINE).read_text())["counts"]["runsPerSeed"]
        check = []
        cases = [
            ("nothing changed", lambda: None, check, None),
            ("a file goes from Modelled to Tested", ledger(modelled, "Tested", test=named), check, "went from Modelled to Tested"),
            ("a file goes from Tested to Todo", ledger(tested, "Todo", "3"), check, "went from Tested to Todo"),
            ("a file with logic becomes Trusted", ledger(modelled, "Trusted"), check, "contains logic"),
            ("a Trusted file becomes Todo", ledger(trusted, "Todo", "6"), check, "Todo files rose(.|\n)*went from Trusted to Todo"),
            ("a new file starts as Todo", lambda: new_file("Todo", "6"), check, "cannot start as Todo"),
            ("a file is renamed and weakened", rename, check, "is gone"),
            ("a test is removed", lambda: replace(test, r"\[TestMethod\]", ""), check, "tests fell"),
            ("a test is ignored", lambda: replace(test, r"\[TestMethod\]", "[TestMethod]\n        [Ignore]"), check, "tests fell"),
            ("a tested file changes", lambda: (copy / "src" / tested).write_bytes((copy / "src" / tested).read_bytes() + b"\n"), check, "changed since faults"),
            ("a modelled file changes", lambda: (copy / "src" / modelled).write_bytes((copy / "src" / modelled).read_bytes() + b"\n"), check, "changed since faults"),
            ("a fault is not noticed", lambda: replace("src/Verification/FAULTS.csv", r",0$", ",1"), check, "faults are not noticed"),
            ("a scenario is removed", lambda: (copy / scenario).unlink(), check, "scenarios fell"),
            ("the baseline is loosened", loosen, check, "was loosened"),
            ("the baseline is loosened by --tighten", lambda: (copy / scenario).unlink(), ["--tighten"], "scenarios fell"),
            ("fewer proofs", lambda: None, ["--at-least", "proofs", str(proofs - 1)], "fewer than"),
            ("as many proofs", lambda: None, ["--at-least", "proofs", str(proofs)], None),
            ("fewer recorded runs", lambda: None, ["--at-least", "runsPerSeed", str(runs - 1)], "fewer than"),
        ]
        for name, change, args, expected in cases:
            change()
            result = subprocess.run([sys.executable, "utils/check-ledger.py", *args], cwd=copy, capture_output=True, text=True)
            right = result.returncode == 0 if expected is None else result.returncode == 1 and re.search(f".*({expected}).*", result.stderr)
            failed += not right
            said = right.group(0).splitlines()[-1] if right and expected else result.stderr.strip() or "accepted"
            print(f"{'ok  ' if right else 'FAIL'} {name}: {said}")
            subprocess.run([*git, "reset", "-q", "--hard"], cwd=copy, check=True)
            subprocess.run([*git, "clean", "-fdq"], cwd=copy, check=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
