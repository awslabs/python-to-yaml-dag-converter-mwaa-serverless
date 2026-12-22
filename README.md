## Python to Yaml Dag Converter for MWAA Serverless

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

Python to Yaml Dag Converter for MWAA Serverless is a command-line tool for converting [Apache Airflow®](https://airflow.apache.org) Dags written in Python to [dag-factory](https://github.com/astronomer/dag-factory) compatible Dags written in YAML.

## Prerequisites

- Python 3.11+
- Docker, [Finch](https://github.com/runfinch/finch) or [Podman](https://podman.io), unless you use
  `--skip-mwaa-serverless-managed-env`
- Linux or macOS. On Windows, run the converter in WSL 2, as paths like `C:\...` can't be mounted
- Podman must be rootless (the default); rootful Podman can't map your user into the container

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

### **Step 2**: Use
```
dag-converter convert dags --requirements requirements.txt
```
Call with the `--help` flag for more options

### **Step 3**: Review
Review the converted Dags in the `output_yaml` folder in the current directory: a `<dag_id>.yaml` and a `<dag_id>.zip`
code package for each Dag

## Options
* `--help` Show help message and exit
* `--output`: PATH Path to output converted YAML Dag(s) to [default: output_yaml]
* `--bucket`: TEXT S3 bucket to upload converted Dags to. Uses local AWS credentials
* `--validate/--no-validate`: Validate the output YAML using DagFactory
* `--debug/--no-debug` Enable logging DagBag objects to .initial_task_attributes before and after conversion
* `--requirements`: FILE requirements.txt with the packages your Dags need; they and their dependencies are added to
  the code package. Only its folder is visible in the container, so keep files it refers to (`-r base.txt`, local
  wheels) there; for a private package index, put `--index-url` or `--extra-index-url` in the file. Downloads are cached
  in `~/.cache/dag-converter/pip`
* `--include`: SRC[:DEST] File or folder to add to the code package at DEST (default: its name). A Dag file is packaged
  alone, so include the files it uses. Can be repeated
* `--exclude`: PATTERN When converting a Dag folder, leave its files out of the code package: a glob matched against
  their path in the folder or any part of it, e.g. `tests` or `'*.csv'`. Can be repeated
* `--skip-mwaa-serverless-managed-env`: Convert in your current Python environment instead of the conversion container,
  without a code package

## How conversion works
`dag-converter convert` runs in a container that matches the MWAA Serverless runtime: Amazon Linux 2023, Python 3.12,
Airflow 3.0.6 and the packages the service provides (`apache-airflow-providers-amazon==9.38.0`,
`apache-airflow-providers-duckdb==0.2.1`, `duckdb==2.0.0`, `boto3==1.43.1`, `dag-factory==1.0.0` and their
dependencies). The image is built on the first run, from the Dockerfile that ships with the converter, and reused
afterwards. After a new version builds its image, the images of earlier versions are removed.

* The container runtime is the first of `finch`, `podman` and `docker` that is installed; set
  `DAG_CONVERTER_CONTAINER_RUNTIME` to choose one. The image is `linux/amd64`, like the service; on Apple Silicon
  it runs emulated. With Finch on Apple Silicon, amd64 needs `rosetta: true` in `~/.finch/finch.yaml`, and every path must be in your home folder or in
  `additional_directories`. Finch on Linux needs root: run the converter with `sudo`, and the files it writes are
  given back to you.
* Your Dag file or folder, the `--requirements` folder and the `--include` sources are mounted read-only. The
  conversion builds the code package's content in `/usr/local/airflow/dags` in the container, as the service extracts
  it, and converts your Dags from there, so paths your Dags compute are the service's.
* `--bucket` uploads from your machine, with your AWS credentials, after the conversion succeeds; nothing is uploaded
  if it fails.

## Code package
MWAA Serverless extracts each workflow's code zip into `/usr/local/airflow/dags`, ahead of its own packages on the
import path. For each Dag, the zip has:
* Every package in `--requirements` and its dependencies, installed with pip in the container (the service's Linux
  x86_64 and Python 3.12), even if the service has it too. The zip comes before the service's packages on the import
  path, so leave out packages the service provides (Airflow, the Amazon provider, boto3) unless you want your version.
  The container has no compiler, so packages that must be compiled from source need a prebuilt wheel.
* If you convert a Dag file, only that file. Helper modules, configs, scripts and anything else it uses must be added
  with `--include`; a missing helper module fails the conversion with an import error, as it would on the service.
* If you convert a Dag folder, the whole folder, except `--exclude` matches, the output folder, and caches and version
  control files such as `__pycache__` and `.git`.
* The `--include` files and folders, at their DEST. A DEST whose top-level name is also in the Dag folder or in the
  packages is an error, as are packages whose top-level names are in the Dag folder.

Scripts in a virtualenv start with the path where it was built, so a virtualenv in the code package must be built at
`/usr/local/airflow/dags/...`, or called through a launcher script with a relative path.

The conversion warns about code packages over the service's 250 MB limit.

## Limitations
* Only AWS operators and AWS provider packages are supported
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
