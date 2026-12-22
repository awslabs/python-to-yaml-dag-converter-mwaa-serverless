"""Apply service-constraints.txt to Airflow's constraints file: each pin replaces Airflow's, a bare name removes it."""

import re
import sys
from pathlib import Path


def name(line: str) -> str:
    return re.sub(r"[-_.]+", "-", line.split("==")[0].strip().lower())


constraints, edits_file = map(Path, sys.argv[1:])
edits = [line.strip() for line in edits_file.read_text().splitlines() if line.strip() and not line.startswith("#")]
removed = {name(edit) for edit in edits}
kept = [line for line in constraints.read_text().splitlines(True) if line.startswith("#") or name(line) not in removed]
with open(constraints, "w") as f:
    f.writelines(kept + [f"{edit}\n" for edit in edits if "==" in edit])
