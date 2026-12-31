"""DAG checks. Need Airflow, so CI runs them inside the project's Airflow image."""
import unittest
from importlib import metadata

try:
    metadata.version("apache-airflow")  # `import airflow` would find the repo's airflow/ folder
    HAS_AIRFLOW = True
except metadata.PackageNotFoundError:
    HAS_AIRFLOW = False


@unittest.skipUnless(HAS_AIRFLOW, "Airflow is not installed")
class DagTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from airflow.models.dagbag import DagBag

        cls.bag = DagBag("/opt/airflow/dags", include_examples=False, read_dags_from_db=False)

    def test_no_import_errors(self):
        self.assertEqual(self.bag.import_errors, {})

    def test_task_order_and_retries(self):
        dag = self.bag.dags["crawl_to_s3_v27"]
        self.assertEqual(
            [task.task_id for task in dag.topological_sort()],
            ["create_s3_bucket", "crawl_to_s3", "load_to_snowflake"],
        )
        self.assertTrue(all(task.retries > 0 for task in dag.tasks))
        self.assertEqual(dag.max_active_runs, 1)


if __name__ == "__main__":
    unittest.main()
