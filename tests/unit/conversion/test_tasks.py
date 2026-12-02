import functools
import unittest
from unittest.mock import Mock, PropertyMock, patch

from airflow.providers.common.sql.hooks.handlers import fetch_all_handler, fetch_one_handler
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.decorators.python import _PythonDecoratedOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk.definitions.mappedoperator import MappedOperator

from dag_converter.conversion.exceptions import InvalidOperatorError
from dag_converter.conversion.tasks import (
    IMPORT_STRING,
    convert_callable_arguments,
    convert_tasks,
    get_operator_parameters,
    is_importable_callable,
    operator_accepts_var_kwargs,
)


class TestConvertTasks(unittest.TestCase):
    def setUp(self):
        self.mock_validator = Mock()
        self.mock_taskflow_parser = Mock()
        self.mock_dag_object = Mock()
        self.mock_dag_object.params = {}

    @patch("dag_converter.conversion.tasks.get_cleanup_dag")
    @patch("dag_converter.conversion.tasks.handle_python_decorator")
    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_basic_task_conversion(self, mock_get_params, mock_handle_python, mock_cleanup):
        """Test basic task conversion"""
        # Setup mocks
        mock_get_params.return_value = ["param1", "retries"]
        self.mock_validator.validate_field.return_value = True

        # Create mock task
        task = Mock()
        task.task_id = "test_task"
        task.task_type = "BashOperator"
        task.__module__ = "airflow.operators.bash"
        task.upstream_task_ids = ["upstream_task"]
        task._is_mapped = False
        task.param1 = "value1"
        task.retries = 3
        task._BaseOperator__init_kwargs = {"param1": "value1", "retries": 3}
        # Ensure _task_module doesn't exist
        del task._task_module

        # Mock dir() to return our attributes
        with patch("builtins.dir", return_value=["task_id", "task_type", "param1", "retries"]):
            self.mock_dag_object.tasks = [task]

            result = convert_tasks(self.mock_taskflow_parser, self.mock_dag_object, "test.py", self.mock_validator)

        expected = {
            "test_task": {
                "operator": "airflow.operators.bash.BashOperator",
                "param1": "value1",
                "retries": 3,
                "dependencies": ["upstream_task"],
            }
        }
        self.assertEqual(result, expected)

    @patch("dag_converter.conversion.tasks.get_cleanup_dag", side_effect=lambda value: value)
    @patch("dag_converter.conversion.tasks.get_operator_parameters", return_value=["retries"])
    def test_only_operator_parameters_are_read(self, mock_get_params, mock_cleanup):
        """Other attributes can be properties with side effects, such as a SQL operator's hook connecting"""
        self.mock_validator.validate_field.return_value = True
        task = Mock(task_id="t", task_type="SQLExecuteQueryOperator", upstream_task_ids=[], retries=3, _is_mapped=False)
        task.__module__ = "airflow.providers.common.sql.operators.sql"
        task._BaseOperator__init_kwargs = {"retries": 3}
        del task._task_module
        type(task)._hook = PropertyMock(side_effect=AssertionError("connected to the database"))
        self.mock_dag_object.tasks = [task]
        with patch("builtins.dir", return_value=["retries", "_hook"]):
            result = convert_tasks(self.mock_taskflow_parser, self.mock_dag_object, "test.py", self.mock_validator)
        self.assertEqual(result["t"]["retries"], 3)
        self.assertNotIn("_hook", result["t"])

    @patch("dag_converter.conversion.tasks.get_cleanup_dag")
    @patch("dag_converter.conversion.tasks.handle_python_decorator")
    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_custom_operator_conversion(self, mock_get_params, mock_handle_python, mock_cleanup):
        """Test custom operator defined in the Dag file keeps its own arguments"""
        mock_get_params.return_value = ["greeting", "env", "dag", "task_group"]
        # The schema does not list the custom operator arguments
        self.mock_validator.validate_field.return_value = False

        task = Mock()
        task.task_id = "greet"
        task.task_type = "GreetOperator"
        task.__module__ = "unusual_prefix_2f500f07efb257480a518fd2ae2d10b7c9df3cd2_my_dag"
        task.upstream_task_ids = []
        task._BaseOperator__init_kwargs = {
            "greeting": "Hi",
            "env": {"A": "1"},
            "dag": Mock(),
            "task_group": Mock(),
        }
        del task._task_module

        with patch("builtins.dir", return_value=["task_id", "task_type"]):
            self.mock_dag_object.tasks = [task]

            result = convert_tasks(self.mock_taskflow_parser, self.mock_dag_object, "my_dag.py", self.mock_validator)

        expected = {
            "greet": {
                "operator": "my_dag.GreetOperator",
                "greeting": "Hi",
                "env": {"A": "1"},
                "dependencies": [],
            }
        }
        self.assertEqual(result, expected)

    @patch("dag_converter.conversion.tasks.operator_accepts_var_kwargs")
    @patch("dag_converter.conversion.tasks.get_cleanup_dag")
    @patch("dag_converter.conversion.tasks.handle_python_decorator")
    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_var_kwargs_arguments(self, mock_get_params, mock_handle_python, mock_cleanup, mock_accepts_var_kwargs):
        """Test arguments read from **kwargs are kept only if the operator accepts **kwargs"""
        mock_get_params.return_value = ["greeting"]
        self.mock_validator.validate_field.return_value = False

        task = Mock()
        task.task_id = "greet"
        task.task_type = "GreetOperator"
        task.__module__ = "my_operators"
        task.upstream_task_ids = []
        task._BaseOperator__init_kwargs = {"greeting": "Hi", "extra": "via_kwargs"}
        del task._task_module
        self.mock_dag_object.tasks = [task]

        for accepts_var_kwargs, expected_extra in [(True, True), (False, False)]:
            mock_accepts_var_kwargs.return_value = accepts_var_kwargs
            with patch("builtins.dir", return_value=["task_id", "task_type"]):
                result = convert_tasks(
                    self.mock_taskflow_parser, self.mock_dag_object, "my_dag.py", self.mock_validator
                )

            self.assertEqual(result["greet"]["greeting"], "Hi")
            self.assertEqual("extra" in result["greet"], expected_extra)

    @unittest.skip("Python operators not supported")
    @patch("dag_converter.conversion.tasks.get_cleanup_dag")
    @patch("dag_converter.conversion.tasks.handle_python_decorator")
    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_python_decorated_operator(self, mock_get_params, mock_handle_python, mock_cleanup):
        """Test Python decorated operator handling"""
        mock_get_params.return_value = ["python_callable"]
        mock_cleanup.return_value = {
            "operator": "airflow.decorators.python._PythonDecoratedOperator",
            "python_callable": "test.func",
            "dependencies": [],
        }
        self.mock_validator.validate_field.return_value = True

        task = Mock(spec=_PythonDecoratedOperator)
        task.task_id = "python_task"
        task.task_type = "_PythonDecoratedOperator"
        task.__module__ = "airflow.decorators.python"
        task.upstream_task_ids = []
        task._is_mapped = False
        task.python_callable = "func"
        task._BaseOperator__init_kwargs = {}
        del task._task_module

        with patch("builtins.dir", return_value=["task_id", "task_type", "python_callable"]):
            self.mock_dag_object.tasks = [task]

            convert_tasks(self.mock_taskflow_parser, self.mock_dag_object, "test.py", self.mock_validator)

        mock_cleanup.assert_called()
        mock_handle_python.assert_called()

    @patch("dag_converter.conversion.tasks.get_cleanup_dag")
    @patch("dag_converter.conversion.tasks.handle_python_decorator")
    @patch("dag_converter.conversion.tasks.handle_dynamic_task_mapping")
    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_dynamic_task_mapping(self, mock_get_params, mock_handle_dtm, mock_handle_python, mock_cleanup):
        """Test dynamic task mapping handling"""
        mock_get_params.return_value = ["param1"]
        self.mock_validator.validate_field.return_value = True

        task = Mock(spec=MappedOperator)
        task.task_id = "mapped_task"
        task.task_type = "BashOperator"
        task.__module__ = "airflow.operators.bash"
        task.upstream_task_ids = []
        task._is_mapped = True
        task.param1 = "value1"
        task._BaseOperator__init_kwargs = {}

        with patch("builtins.dir", return_value=["task_id", "task_type", "param1"]):
            self.mock_dag_object.tasks = [task]

            convert_tasks(self.mock_taskflow_parser, self.mock_dag_object, "test.py", self.mock_validator)

        mock_handle_dtm.assert_called()

    @patch("dag_converter.conversion.tasks.get_cleanup_dag")
    @patch("dag_converter.conversion.tasks.handle_python_decorator")
    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_task_module_handling(self, mock_get_params, mock_handle_python, mock_cleanup):
        """Test _task_module attribute handling"""
        mock_get_params.return_value = ["param1"]
        self.mock_validator.validate_field.return_value = True

        task = Mock(spec=MappedOperator)
        task.task_id = "dtm_task"
        task.task_type = "BashOperator"
        task._task_module = "airflow.operators.bash"
        task.__module__ = "different.module"
        task.upstream_task_ids = []
        task._is_mapped = False
        task.param1 = "value1"
        task.expand_input.value = {"op_kwargs": {"param1": "value1"}}
        task.partial_kwargs = {"python_callable": "func", "retries": 3}
        task._BaseOperator__init_kwargs = {}

        with patch("builtins.dir", return_value=["task_id", "task_type", "param1"]):
            self.mock_dag_object.tasks = [task]

            result = convert_tasks(self.mock_taskflow_parser, self.mock_dag_object, "test.py", self.mock_validator)

        self.assertEqual(result["dtm_task"]["operator"], "airflow.operators.bash.BashOperator")

    @patch("dag_converter.conversion.tasks.get_cleanup_dag")
    @patch("dag_converter.conversion.tasks.handle_python_decorator")
    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_special_operator_cleanup(self, mock_get_params, mock_handle_python, mock_cleanup):
        """Test special operator field cleanup"""
        mock_get_params.return_value = ["flow_update", "config"]

        def validate_side_effect(section, key, value):
            return key in ["flow_update", "config"]

        self.mock_validator.validate_field.side_effect = validate_side_effect

        # Test AppFlow operator
        task1 = Mock()
        task1.task_id = "appflow_task"
        task1.task_type = "AppFlowOperator"
        task1.__module__ = "airflow.providers.amazon.aws.operators.appflow"
        task1.upstream_task_ids = []
        task1._is_mapped = False
        task1.flow_update = "update"
        task1._BaseOperator__init_kwargs = {}
        del task1._task_module

        # Test SageMaker operator
        task2 = Mock()
        task2.task_id = "sagemaker_task"
        task2.task_type = "SageMakerStartPipelineOperator"
        task2.__module__ = "airflow.providers.amazon.aws.operators.sagemaker"
        task2.upstream_task_ids = []
        task2._is_mapped = False
        task2.config = "config"
        task2._BaseOperator__init_kwargs = {}
        del task2._task_module

        with patch("builtins.dir", return_value=["task_id", "task_type", "flow_update", "config"]):
            self.mock_dag_object.tasks = [task1, task2]

            result = convert_tasks(self.mock_taskflow_parser, self.mock_dag_object, "test.py", self.mock_validator)

        # flow_update should be removed from appflow task
        self.assertNotIn("flow_update", result["appflow_task"])
        # config should be removed from sagemaker task
        self.assertNotIn("config", result["sagemaker_task"])

    @patch("dag_converter.conversion.tasks.get_cleanup_dag")
    @patch("dag_converter.conversion.tasks.handle_python_decorator")
    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_skip_dtm_keywords(self, mock_get_params, mock_handle_python, mock_cleanup):
        """Test skipping DTM keywords"""
        mock_get_params.return_value = ["op_kwargs_expand_input", "expand_input", "partial_kwargs", "param1"]
        self.mock_validator.validate_field.return_value = True

        task = Mock()
        task.task_id = "test_task"
        task.task_type = "BashOperator"
        task.__module__ = "airflow.operators.bash"
        task.upstream_task_ids = []
        task._is_mapped = False
        task.op_kwargs_expand_input = "expand"
        task.expand_input = "expand"
        task.partial_kwargs = "partial"
        task.param1 = "value1"
        task._BaseOperator__init_kwargs = {}

        with patch(
            "builtins.dir",
            return_value=["task_id", "task_type", "op_kwargs_expand_input", "expand_input", "partial_kwargs", "param1"],
        ):
            self.mock_dag_object.tasks = [task]

            result = convert_tasks(self.mock_taskflow_parser, self.mock_dag_object, "test.py", self.mock_validator)

        # DTM keywords should not be in result
        self.assertNotIn("op_kwargs_expand_input", result["test_task"])
        self.assertNotIn("expand_input", result["test_task"])
        self.assertNotIn("partial_kwargs", result["test_task"])
        # Regular param should be included
        self.assertIn("param1", result["test_task"])


def module_level_function():
    pass


class TestIsImportableCallable(unittest.TestCase):
    def test_module_level_function(self):
        """Test module-level functions can be imported"""
        self.assertTrue(is_importable_callable(module_level_function))
        self.assertTrue(is_importable_callable(functools.reduce))

    def test_not_importable_callables(self):
        """Test lambdas, nested functions, methods and partials cannot be imported"""

        def nested():
            pass

        class Callables:
            def method(self):
                pass

        self.assertFalse(is_importable_callable(lambda: 1))
        self.assertFalse(is_importable_callable(nested))
        self.assertFalse(is_importable_callable(Callables().method))
        self.assertFalse(is_importable_callable(functools.partial(module_level_function)))
        self.assertFalse(is_importable_callable(None))


class TestOperatorAcceptsVarKwargs(unittest.TestCase):
    def test_operator_accepts_var_kwargs(self):
        """Test detection of **kwargs in the operator __init__"""

        class WithKwargs:
            def __init__(self, name, **kwargs):
                pass

        class WithoutKwargs:
            def __init__(self, name):
                pass

        self.assertTrue(operator_accepts_var_kwargs(WithKwargs))
        self.assertFalse(operator_accepts_var_kwargs(WithoutKwargs))


class TestGetOperatorParameters(unittest.TestCase):
    """Test cases for the get_operator_parameters function"""

    def test_s3_operator_parameters(self):
        """Test that get_operator_parameters returns expected parameters for S3Operator"""
        # Test with S3CreateBucketOperator as an example S3 operator
        operator_string = "airflow.providers.amazon.aws.operators.s3.S3CreateBucketOperator"

        parameters = get_operator_parameters(operator_string)

        # Verify that the function returns a list
        self.assertIsInstance(parameters, list)

        # Verify that common S3 operator parameters are included
        expected_params = ["bucket_name", "aws_conn_id", "region_name"]
        for param in expected_params:
            self.assertIn(param, parameters, f"Parameter '{param}' should be in S3Operator parameters")

        # Verify that basic operator parameters are also included
        basic_params = ["task_id", "retries", "retry_delay"]
        for param in basic_params:
            self.assertIn(param, parameters, f"Basic parameter '{param}' should be in operator parameters")

    def test_empty_operator_parameters(self):
        """Test that get_operator_parameters returns expected parameters for EmptyOperator"""
        operator_string = "airflow.providers.standard.operators.empty.EmptyOperator"

        parameters = get_operator_parameters(operator_string)

        # Verify that the function returns a list
        self.assertIsInstance(parameters, list)

        # Verify that basic operator parameters are included
        expected_params = ["task_id", "retries", "retry_delay", "depends_on_past", "wait_for_downstream"]
        for param in expected_params:
            self.assertIn(param, parameters, f"Parameter '{param}' should be in EmptyOperator parameters")

        # Verify that the list is not empty
        self.assertGreater(len(parameters), 0, "EmptyOperator should have at least some parameters")

    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_params_filtered_when_matching_dag_params(self, mock_get_params):
        """Test that task params are filtered when they match DAG params"""
        mock_get_params.return_value = ["params", "task_id"]
        mock_validator = Mock()
        mock_validator.validate_field.return_value = True
        mock_taskflow_parser = Mock()

        # Create DAG with params
        mock_dag = Mock()
        mock_dag.params = {"s3_bucket": "test-bucket", "s3_prefix": "test-prefix"}

        # Create task with same params (inherited)
        task = Mock()
        task.task_id = "test_task"
        task.task_type = "S3CreateObjectOperator"
        task.__module__ = "airflow.providers.amazon.aws.operators.s3"
        task.upstream_task_ids = []
        task._is_mapped = False
        task.params = {"s3_bucket": "test-bucket", "s3_prefix": "test-prefix"}
        task._BaseOperator__init_kwargs = {}
        del task._task_module

        with patch("builtins.dir", return_value=["task_id", "params"]):
            mock_dag.tasks = [task]
            result = convert_tasks(mock_taskflow_parser, mock_dag, "test.py", mock_validator)

        # params should be filtered out since they match DAG params
        self.assertNotIn("params", result["test_task"])

    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_params_kept_when_different_from_dag_params(self, mock_get_params):
        """Test that task params are kept when they differ from DAG params"""
        mock_get_params.return_value = ["params", "task_id"]
        mock_validator = Mock()
        mock_validator.validate_field.return_value = True
        mock_taskflow_parser = Mock()

        # Create DAG with params
        mock_dag = Mock()
        mock_dag.params = {"s3_bucket": "test-bucket"}

        # Create task with different params
        task = Mock()
        task.task_id = "test_task"
        task.task_type = "S3CreateObjectOperator"
        task.__module__ = "airflow.providers.amazon.aws.operators.s3"
        task.upstream_task_ids = []
        task._is_mapped = False
        task.params = {"s3_bucket": "different-bucket", "custom_param": "value"}
        task._BaseOperator__init_kwargs = {}
        del task._task_module

        with patch("builtins.dir", return_value=["task_id", "params"]):
            mock_dag.tasks = [task]
            result = convert_tasks(mock_taskflow_parser, mock_dag, "test.py", mock_validator)

        # params should be kept since they differ from DAG params
        self.assertIn("params", result["test_task"])
        self.assertEqual(result["test_task"]["params"], {"s3_bucket": "different-bucket", "custom_param": "value"})

    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_empty_params_filtered_when_dag_params_empty(self, mock_get_params):
        """Test that empty task params are filtered when DAG params are also empty"""
        mock_get_params.return_value = ["params", "task_id"]
        mock_validator = Mock()
        mock_validator.validate_field.return_value = True
        mock_taskflow_parser = Mock()

        # Create DAG with empty params
        mock_dag = Mock()
        mock_dag.params = {}

        # Create task with empty params
        task = Mock()
        task.task_id = "test_task"
        task.task_type = "S3CreateObjectOperator"
        task.__module__ = "airflow.providers.amazon.aws.operators.s3"
        task.upstream_task_ids = []
        task._is_mapped = False
        task.params = {}
        task._BaseOperator__init_kwargs = {}
        del task._task_module

        with patch("builtins.dir", return_value=["task_id", "params"]):
            mock_dag.tasks = [task]
            result = convert_tasks(mock_taskflow_parser, mock_dag, "test.py", mock_validator)

        # empty params should be filtered out
        self.assertNotIn("params", result["test_task"])

    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_identical_params_filtered_even_when_in_init_kwargs(self, mock_get_params):
        """Test that task params are filtered when they match DAG params even if in init_kwargs"""
        mock_get_params.return_value = ["params", "task_id"]
        mock_validator = Mock()
        mock_validator.validate_field.return_value = True
        mock_taskflow_parser = Mock()

        # Create DAG with params
        mock_dag = Mock()
        mock_dag.params = {"s3_bucket": "test-bucket", "s3_prefix": "test-prefix"}

        # Create task with identical params in init_kwargs (Airflow auto-adds them)
        task = Mock()
        task.task_id = "test_task"
        task.task_type = "S3CreateObjectOperator"
        task.__module__ = "airflow.providers.amazon.aws.operators.s3"
        task.upstream_task_ids = []
        task._is_mapped = False
        task.params = {"s3_bucket": "test-bucket", "s3_prefix": "test-prefix"}
        task._BaseOperator__init_kwargs = {"params": {"s3_bucket": "test-bucket", "s3_prefix": "test-prefix"}}
        del task._task_module

        with patch("builtins.dir", return_value=["task_id", "params"]):
            mock_dag.tasks = [task]
            result = convert_tasks(mock_taskflow_parser, mock_dag, "test.py", mock_validator)

        # params should be filtered since they match DAG params (not explicitly different)
        self.assertNotIn("params", result["test_task"])

    @patch("dag_converter.conversion.tasks.get_operator_parameters")
    def test_params_kept_when_same_key_different_value(self, mock_get_params):
        """Test that task params are kept when they have same key but different value from DAG params"""
        mock_get_params.return_value = ["params", "task_id"]
        mock_validator = Mock()
        mock_validator.validate_field.return_value = True
        mock_taskflow_parser = Mock()

        # Create DAG with params
        mock_dag = Mock()
        mock_dag.params = {"s3_bucket": "dag-bucket"}

        # Create task with same key but different value
        task = Mock()
        task.task_id = "test_task"
        task.task_type = "S3CreateObjectOperator"
        task.__module__ = "airflow.providers.amazon.aws.operators.s3"
        task.upstream_task_ids = []
        task._is_mapped = False
        task.params = {"s3_bucket": "task-bucket"}
        task._BaseOperator__init_kwargs = {}
        del task._task_module

        with patch("builtins.dir", return_value=["task_id", "params"]):
            mock_dag.tasks = [task]
            result = convert_tasks(mock_taskflow_parser, mock_dag, "test.py", mock_validator)

        # params should be kept since value differs (task overrides DAG)
        self.assertIn("params", result["test_task"])
        self.assertEqual(result["test_task"]["params"], {"s3_bucket": "task-bucket"})


class TestCallableArguments(unittest.TestCase):
    def test_default_callable_is_left_out(self):
        task = SQLExecuteQueryOperator(task_id="q", sql="select 1", handler=fetch_all_handler)
        task_dict = {"operator": "x", "sql": "select 1", "handler": fetch_all_handler}
        convert_callable_arguments(task_dict, task, "q")
        self.assertEqual(task_dict, {"operator": "x", "sql": "select 1"})

    def test_other_callables_are_written_in_a_form_dag_factory_imports(self):
        from dagfactory.utils import cast_with_type

        task = SQLExecuteQueryOperator(task_id="q", sql="select 1", handler=fetch_one_handler)
        task_dict = {"handler": fetch_one_handler, "output_processor": [fetch_all_handler]}
        convert_callable_arguments(task_dict, task, "q")
        self.assertEqual(
            task_dict["handler"],
            {"__type__": IMPORT_STRING, "__args__": ["airflow.providers.common.sql.hooks.handlers.fetch_one_handler"]},
        )
        # dag-factory calls __type__ mappings while loading the YAML, which gives back the function
        self.assertIs(cast_with_type(task_dict["handler"]), fetch_one_handler)
        self.assertEqual(cast_with_type(task_dict["output_processor"]), [fetch_all_handler])

    def test_python_callable_and_callbacks_are_left_as_they_are(self):
        task = BashOperator(task_id="b", bash_command="echo")
        task_dict = {"python_callable": fetch_all_handler, "on_failure_callback": [fetch_one_handler, lambda: None]}
        convert_callable_arguments(task_dict, task, "b")
        self.assertEqual(task_dict["python_callable"], fetch_all_handler)
        self.assertEqual(task_dict["on_failure_callback"][0], fetch_one_handler)

    def test_callables_that_cannot_be_imported_fail(self):
        task = BashOperator(task_id="b", bash_command="echo")
        for value in (lambda: None, functools.partial(fetch_all_handler, None)):
            with self.assertRaises(InvalidOperatorError) as ctx:
                convert_callable_arguments({"handler": value}, task, "b")
            self.assertIn("Task b: argument handler", str(ctx.exception))
