#!/usr/bin/env python3
"""Convert code_package_project with the dag-converter CLI and check the code packages and YAML it writes."""

import os
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

repo = Path(__file__).resolve().parents[2]
project = Path(__file__).with_name("code_package_project")

DAG_IDS = ["report_us_east_1", "report_eu_west_1"]
# The whole Dag folder
LOCAL_FILES = {
    "common/__init__.py",
    "common/transform.py",
    "common/utils.py",
    "configs/regions.txt",
    "regional_reports.py",
    "scripts/finish.sh",
    "templates/report.sql",
}
# humanize is not pre-installed on the service; boto3 and pyyaml, which the Dag also imports, are
BUNDLED_TOP_LEVEL = {"humanize", "humanize-4.12.3.dist-info"}
YAML_LINES = [
    "python_callable: common.utils.report",
    "bash_command: 'bash /usr/local/airflow/dags/scripts/finish.sh '",
]


def check(work: Path) -> list[str]:
    errors = []
    for dag_id in DAG_IDS:
        zip_path = work / "out" / f"{dag_id}.zip"
        if not zip_path.exists():
            errors.append(f"{zip_path.name} was not written")
            continue
        names = set(zipfile.ZipFile(zip_path).namelist())
        local = {n for n in names if n.split("/")[0] not in BUNDLED_TOP_LEVEL}
        if local != LOCAL_FILES:
            errors.append(f"{zip_path.name}: local files {sorted(local)}, expected {sorted(LOCAL_FILES)}")
        top_level = {n.split("/")[0] for n in names - local}
        if top_level != BUNDLED_TOP_LEVEL:
            errors.append(f"{zip_path.name}: bundled {sorted(top_level)}, expected {sorted(BUNDLED_TOP_LEVEL)}")
        yaml_text = (work / "out" / f"{dag_id}.yaml").read_text()
        errors += [f"{dag_id}.yaml lacks: {line}" for line in YAML_LINES if line not in yaml_text]
        if str(work) in yaml_text:
            errors.append(f"{dag_id}.yaml contains the local path {work}")
    return errors


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp).resolve() / "project"
        shutil.copytree(project, work)
        command = [sys.executable, "-m", "dag_converter.cli", "convert", "dags", "--output", "out"]
        command += ["--requirements", "requirements.txt"]
        env = {**os.environ, "PYTHONPATH": os.pathsep.join(filter(None, [str(repo), os.environ.get("PYTHONPATH")]))}
        # Run from the project root, so ./dags is the Dag folder
        result = subprocess.run(command, cwd=work, env=env)
        errors = [f"dag-converter exited with {result.returncode}"] if result.returncode else check(work)
    print(f"\nCODE PACKAGE: {'FAILED' if errors else 'PASSED'}")
    for error in errors:
        print(f"  - {error}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
