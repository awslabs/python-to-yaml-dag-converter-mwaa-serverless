set -e
python3 dev/integ_test/test_runner.py dev/integ_test/python_test_folder dev/integ_test/yaml_output_folder
python3 dev/integ_test/managed_runner.py dev/integ_test/python_test_folder "$(mktemp -d)"
python3 dev/integ_test/code_package_runner.py
