#!/usr/bin/env python3
"""check.py <task.lean> <solution.lean>: exit 0 iff the solution proves the task.
Rules: the task's theorem statement is unchanged, no sorry/admit/native_decide,
Lean accepts the file, and only the standard axioms are used."""
import re, subprocess, sys

def norm(s): return re.sub(r"\s+", " ", s).strip()
task, sol = open(sys.argv[1]).read(), open(sys.argv[2]).read()

# statement = from "theorem putnam_…" up to the ":=" before the final sorry
m = re.search(r"(theorem\s+putnam_\w+.*?):=\s*sorry\s*$", task, re.S)
if not m: sys.exit("task has no theorem ... := sorry")
stmt = norm(m.group(1))
if stmt not in norm(sol): sys.exit("FAIL: theorem statement changed")
name = re.search(r"theorem\s+(putnam_\w+)", stmt).group(1)
body = re.sub(r"--.*|/-.*?-/", "", sol, flags=re.S)
for bad in ("sorry", "admit", "native_decide", "axiom "):
    if re.search(r"\b" + bad.strip() + r"\b", body): sys.exit(f"FAIL: uses {bad.strip()}")

probe = "/tmp/_check.lean"
open(probe, "w").write(sol + f"\n\n#print axioms {name}\n")
r = subprocess.run(["lake", "env", "lean", probe], capture_output=True, text=True, cwd="/project")
out = r.stdout + r.stderr
if r.returncode != 0 or "error" in out: sys.exit("FAIL: lean\n" + out[-2000:])
used = re.findall(r"\[(.*?)\]", out.split("depends on axioms")[-1], re.S)
axioms = {a.strip() for a in (used[0].split(",") if used else [])}
if not axioms <= {"propext", "Classical.choice", "Quot.sound"}: sys.exit(f"FAIL: axioms {axioms}")
print("PASS", name)
