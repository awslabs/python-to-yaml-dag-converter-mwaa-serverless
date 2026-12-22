#!/usr/bin/env python3
"""Convert a temporary copy of code_package_project in code package mode, in process, and check the code packages,
YAML and manifest it writes. The Dag folder is built in a temporary folder instead of /usr/local/airflow/dags."""

import json
import os
import shutil
import sys
import tempfile
import zipfile
from pathlib import Path

repo = Path(__file__).resolve().parents[2]
project = Path(__file__).with_name("code_package_project")

DAG_IDS = ["report_us_east_1", "report_eu_west_1"]
# The whole Dag folder minus --exclude notes.txt
LOCAL_FILES = {
    "common/__init__.py",
    "common/transform.py",
    "common/utils.py",
    "configs/regions.txt",
    "regional_reports.py",
    "scripts/finish.sh",
    "templates/report.sql",
    "unused_helper.py",
    "python3-virtualenv/tool/bin/tool",
}
EXECUTABLES = {"scripts/finish.sh", "python3-virtualenv/tool/bin/tool"}
# humanize is not pre-installed; boto3 and pyyaml, which the Dag also imports, are
BUNDLED_TOP_LEVEL = {"humanize", "humanize-4.12.3.dist-info"}
YAML_LINES = [
    "python_callable: common.utils.report",
    "python_callable: regional_reports.summarize",
    "bash_command: ls {dags}/templates",
    "bash_command: 'bash {dags}/scripts/finish.sh '",
    "bash_command: {dags}/python3-virtualenv/tool/bin/tool --version",
]


def check(dags: Path, out: Path) -> list[str]:
    errors = []
    manifest = json.loads((out / "manifest.json").read_text())
    if sorted(manifest["dag_ids"]) != sorted(DAG_IDS):
        errors.append(f"manifest: {manifest}")
    for dag_id in DAG_IDS:
        with zipfile.ZipFile(out / f"{dag_id}.zip") as zf:
            infos = {info.filename: info for info in zf.infolist()}
        local = {n for n in infos if n.split("/")[0] not in BUNDLED_TOP_LEVEL}
        if local != LOCAL_FILES:
            errors.append(f"{dag_id}.zip: local files {sorted(local)}, expected {sorted(LOCAL_FILES)}")
        top_level = {n.split("/")[0] for n in set(infos) - local}
        if top_level != BUNDLED_TOP_LEVEL:
            errors.append(f"{dag_id}.zip: bundled {sorted(top_level)}, expected {sorted(BUNDLED_TOP_LEVEL)}")
        errors += [f"{dag_id}.zip: {n} is not executable" for n in EXECUTABLES if not infos[n].external_attr >> 16 & 1]
        # Long lines wrap in the YAML
        yaml_text = " ".join((out / f"{dag_id}.yaml").read_text().split())
        lines = [line.format(dags=dags) for line in YAML_LINES]
        errors += [f"{dag_id}.yaml lacks: {line}" for line in lines if line not in yaml_text]
    return errors


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp).resolve()
        # Never touch the developer's Airflow home
        os.environ["AIRFLOW_HOME"] = str(tmp / "airflow_home")
        (tmp / "airflow_home").mkdir()
        sys.path.insert(0, str(repo))
        from dag_converter.conversion_manager import ConversionManager

        root = tmp / "airflow"
        shutil.copytree(project, root)
        out = tmp / "out"

        def convert(input_path: Path, package_root: Path) -> None:
            ConversionManager(
                s3_bucket=None,
                code_package=True,
                requirements=root / "requirements.txt",
                includes=[],
                excludes=["notes.txt"],
                manifest=out / "manifest.json",
                package_root=package_root,
            ).start_conversion_process(input_path, out, user_validate=True)

        errors = []
        # A Dag file comes alone, without the helper package next to it
        try:
            convert(root / "dags" / "regional_reports.py", tmp / "file_dags")
            errors.append("converting the file alone succeeded")
        except Exception as e:
            if "No module named 'common'" not in str(e):
                errors.append(f"converting the file alone: {e}")
        try:
            convert(root / "dags", tmp / "dags")
            errors += check(tmp / "dags", out)
        except Exception as e:
            errors.append(f"conversion failed: {e}")
    print(f"\nCODE PACKAGE: {'FAILED' if errors else 'PASSED'}")
    for error in errors:
        print(f"  - {error}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
