## Python to Yaml Dag Converter for MWAA Serverless

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

Python to Yaml Dag Converter for MWAA Serverless is a command-line tool for converting [Apache Airflow®](https://airflow.apache.org) Dags written in Python to [dag-factory](https://github.com/astronomer/dag-factory) compatible Dags written in YAML.

## Prerequisites

- Python 3.11+

## Benefits
- Onboard existing Python Dags to declarative YAML
- Ensures compatibility with DagFactory 1.0
- Convert Python Dags to MWAA Serverless compatible YAML
- Upload converted YAML to S3

## ⚡ Quick Start

### **Step 1**: Install
```
pip install python-to-yaml-dag-converter-mwaa-serverless
```
This installs only the command-line tool: Dags are converted in an isolated environment with Apache Airflow (see
[Conversion environment](#conversion-environment)). To also install Airflow and the other conversion packages in the
current environment, for `--skip-mwaa-serverless-managed-env`, install the `airflow` extra into a fresh virtual
environment (it pins Apache Airflow 3.0.6, replacing any other Airflow version there):
```
pip install 'python-to-yaml-dag-converter-mwaa-serverless[airflow]'
```

### **Step 2**: Use
```
dag-converter convert <python-dag-file>
```
Call with the `--help` flag for more options

If your Dags import packages that the [conversion environment](#conversion-environment) doesn't include, list them in a requirements file:
```
dag-converter convert <python-dag-file> --requirements requirements.txt
```

### **Step 3**: Review
Review the converted Dags in the `output_yaml` folder in the current directory

## Options
* `--help` Show help message and exit
* `--output`: PATH Path to output converted YAML Dag(s) to [default: output_yaml]
* `--bucket`: TEXT S3 bucket to upload converted Dags and their code packages to. Uses local AWS credentials
* `--validate/--no-validate`: Validate the output YAML using DagFactory
* `--debug/--no-debug` Enable logging DagBag objects to .initial_task_attributes before and after conversion
* `--requirements`: FILE requirements.txt with extra packages your Dags import; they are bundled in the code package. The conversion environment comes with Python 3.12 and apache-airflow==3.0.6, apache-airflow-providers-amazon==9.30.0, dag-factory==1.0.0, boto3==1.43.1, botocore==1.43.1
* `--include`: SRC[:DEST] File or folder to add to every code package at DEST (default: SRC's name), for files outside the Dag folder such as a separately built tool runtime. Paths to SRC in the YAML point to it. Repeatable
* `--skip-mwaa-serverless-managed-env`: Parse Dags with the packages in your current Python environment instead of the isolated conversion environment. Needs the `airflow` extra installed. `--requirements` is not installed, but still bundled in the code package

## Conversion environment
`dag-converter convert` parses your Dags in an isolated environment that matches MWAA Serverless: Python 3.12,
Apache Airflow 3.0.6 and the service's versions of the Amazon provider, dag-factory, boto3 and botocore, plus any
packages from `--requirements`. If your requirements pin one of those packages to a different version, the service
version is used instead and a warning is shown.

* The first run needs network access: it downloads the packages (and Python 3.12 if it is not installed), which
  may take a minute. Later runs reuse the cached environment.
* Private package indexes are used when set through the `PIP_INDEX_URL` and `PIP_EXTRA_INDEX_URL` environment
  variables (`pip.conf` is not read).
* Environments are created with `uv tool run` and cached in `~/.cache/dag-converter` (`$XDG_CACHE_HOME/dag-converter`
  if set, `%LOCALAPPDATA%\dag-converter` on Windows). A changed requirements file, including files it includes with
  `-r`, gets a new environment. Cleanup is automatic: unused environments are pruned once a week.
* `dag-converter cache info` shows the cache location and size; `dag-converter cache clean` deletes it.
* Dags are parsed with a temporary Airflow home laid out like the service's `/usr/local/airflow`, with `dags` linking
  to the [Dag folder](#code-package), also with `--skip-mwaa-serverless-managed-env`. If the Dag folder is
  `<project>/dags`, the project folder's other files and folders are linked into the temporary home too, as they would
  be in the Airflow home (except `airflow.cfg`, `airflow.db`, `webserver_config.py` and `logs`). The converter sets
  `AIRFLOW_HOME`, `AIRFLOW__CORE__DAGS_FOLDER`, `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` (a temporary SQLite database,
  for Dags that use `Variable.get` and similar while parsing), `AIRFLOW__CORE__LOAD_EXAMPLES=False`
  and `AIRFLOW__COSMOS__ENABLE_CACHE=False`; any of them you set yourself is kept. Paths in the temporary home are
  written as `/usr/local/airflow/...` in the YAML. `~/airflow` and its `airflow.cfg` are not used, so connections,
  variables and secrets configured there are not available while parsing; set them with environment variables
  (`AIRFLOW_CONN_<ID>`, `AIRFLOW_VAR_<KEY>`). The temporary home is deleted afterwards, or kept with `--debug`.

## Code package
MWAA Serverless extracts a workflow's code zip to `/usr/local/airflow/dags`, which is on the import path. The
converter writes `<dag_id>.zip` next to each `<dag_id>.yaml`, the way
[aws-lambda-builders](https://github.com/aws/aws-lambda-builders) builds a Lambda zip:

* The Dag folder is `./dags` if it contains the input, otherwise the input's folder (a file's parent). It is on the
  import path while converting, as on the service.
* The whole Dag folder is packaged, except the output folder and caches, version control and editor files
  (`__pycache__`, `*.pyc`, `.git`, `.idea`, `.vscode`, `.pytest_cache`, ...). A virtualenv in the Dag folder is
  packaged with a warning: it was built for your machine, not for the service.
* The packages in `--requirements` are bundled at the zip root, with their dependencies, as Linux x86_64 / Python 3.12
  wheels (`manylinux_2_34`, as for Lambda's Python 3.12 runtime). Packages without such a wheel cannot be bundled.
  Packages pre-installed on the service and their dependencies are left out, because the service's versions take
  precedence (except `duckdb`, which you can replace), and requirements that conflict with them are reported.
  Packages your Dags import that are not pre-installed must be in `--requirements`.
* `--include` files are copied as they are (without `__pycache__` and `*.pyc`), with their file modes, so scripts stay
  executable. `DEST` must not clash with the Dag folder or `--requirements`.
* The YAML, not the Python Dag, runs on the service, and only `/usr/local/airflow/dags` holds your files there.
  Paths in the YAML are rewritten as follows (the longest matching local path wins):
  * the Dag folder becomes `/usr/local/airflow/dags`;
  * each `--include SRC:DEST` becomes `/usr/local/airflow/dags/DEST`;
  * the temporary Airflow home becomes `/usr/local/airflow`. Paths through its links to the project folder count as
    the project folder's files, so they need an `--include` too.
* After rewriting, the conversion fails before anything is written as valid or uploaded if a path is under
  `/usr/local/airflow` but outside `dags`, or under `dags` but not in the code package (globs are checked up to the
  first wildcard). Any other path under your home folder, or one that exists on your machine outside system folders
  such as `/bin`, `/usr`, `/tmp` and `/var`, produces a warning naming the task and field: it is not packaged, so add
  it with `--include`.
* The service rejects code packages over 250 MB uncompressed; larger packages are written with a warning.

### Tools that run as a separate process (dbt and similar)
Tools such as dbt often need versions that conflict with the packages the service provides, so `--requirements`
can't bundle them. Build them into their own folder for the service instead, and add it with `--include`:

```sh
uv pip install --target dbt_runtime/lib --python-platform x86_64-manylinux_2_34 --python-version 3.12 \
    --only-binary :all: dbt-core dbt-redshift
mkdir -p dbt_runtime/bin
cat > dbt_runtime/bin/dbt <<'SH'
#!/bin/sh
# Run dbt from lib/ only, without the service's site-packages
here="$(cd "$(dirname "$0")/.." && pwd)"
PYTHONPATH="$here/lib" exec python3 -S -c 'from dbt.cli.main import cli; cli()' "$@"
SH
chmod +x dbt_runtime/bin/dbt
dag-converter convert dags --include "$PWD/dbt_runtime"
```

In the Dag, point the tool at `<local path>/dbt_runtime/bin/dbt` (for Cosmos, `ExecutionConfig(dbt_executable_path=...)`);
the converter rewrites it to `/usr/local/airflow/dags/dbt_runtime/bin/dbt`.

Dags written for MWAA that build the path from `AIRFLOW_HOME`, such as
`AIRFLOW_HOME / "python3-virtualenv/dbt-env/bin/dbt"`, work if the folder is next to `dags` in the project folder
and included at the same place:

```sh
mkdir -p python3-virtualenv && mv dbt_runtime python3-virtualenv/dbt-env
dag-converter convert dags/my_dbt_dag.py --include python3-virtualenv/dbt-env:python3-virtualenv/dbt-env
```

The path is written as `/usr/local/airflow/dags/python3-virtualenv/dbt-env/bin/dbt`. Cosmos' default `LoadMode.DBT_LS` runs `dbt ls` while
converting, so that also needs a dbt that runs on your machine (for example on `PATH`); `LoadMode.DBT_MANIFEST`
doesn't.

## Limitations
* Behavior that is not supported in `dag-factory` will not be converted
* Dynamic task mapping conversion is not supported

## Examples
* See supported [examples](https://github.com/awslabs/python-to-yaml-dag-converter-mwaa-serverless/blob/main/dev/integ_test/python_test_folder/supported)
* Try one out
```
dag-converter convert airflow_s3.py
```

## Contributing and Bug Reporting

See [CONTRIBUTING](CONTRIBUTING.md#contributing-guidelines) for more information.

## Security

See [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications) for more information.

## License

This project is licensed under the Apache-2.0 License.
