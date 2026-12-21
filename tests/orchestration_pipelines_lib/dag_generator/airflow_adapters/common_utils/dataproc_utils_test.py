# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Unit tests for Dataproc utility functions."""

import os

import unittest
from unittest.mock import patch
from orchestration_pipelines_lib.dag_generator.airflow_adapters.common_utils import (
    dataproc_utils as util,
)


class DataprocUtilsTest(unittest.TestCase):
    def test_get_pyspark_batch_config_notebook(self):
        """Tests batch config generation for a notebook action."""
        # Creating an object to match the attribute access in the function (action.type)
        action = type(
            "obj",
            (object,),
            {
                "type": "notebook",
                "filename": "my_analysis.ipynb",
                "archives": ["gs://bucket/archive.zip"],
                "py_files": [],
                "params": {"date": "2026-06-19"},
            },
        )

        with patch.dict(os.environ, {"GCS_BUCKET": "example-bucket"}):
            config = util.get_pyspark_batch_config(
                action, "gs://wrapper/run_notebook.py"
            )

            self.assertEqual(
                config["main_python_file_uri"], "gs://wrapper/run_notebook.py"
            )
            self.assertEqual(
                config["args"],
                [
                    "my_analysis.ipynb",
                    "example-bucket",
                    "{{ run_id }}",
                    '{"date": "2026-06-19"}',
                ],
            )
            self.assertEqual(
                config["archive_uris"], ["gs://bucket/archive.zip"]
            )

    def test_get_pyspark_batch_config_notebook_custom_output_uri_prefix(self):
        """Tests batch config passes custom outputUriPrefix (trailing slashes stripped)."""
        for raw_prefix, expected_arg in [
            (
                "gs://custom-bucket/notebooks/out/",
                "gs://custom-bucket/notebooks/out",
            ),
            (
                "gs://custom-bucket/notebooks/out",
                "gs://custom-bucket/notebooks/out",
            ),
            ("gs://custom-bucket/", "gs://custom-bucket"),
            ("gs://custom-bucket///", "gs://custom-bucket"),
        ]:
            with self.subTest(raw_prefix=raw_prefix):
                action = type(
                    "obj",
                    (object,),
                    {
                        "type": "notebook",
                        "filename": "gs://src-bucket/my_analysis.ipynb",
                        "archives": [],
                        "py_files": [],
                        "params": None,
                        "output_uri_prefix": raw_prefix,
                    },
                )
                with patch.dict(os.environ, {"GCS_BUCKET": "composer-bucket"}):
                    config = util.get_pyspark_batch_config(
                        action, "gs://wrapper/run_notebook.py"
                    )
                    self.assertEqual(
                        config["args"],
                        [
                            "gs://src-bucket/my_analysis.ipynb",
                            expected_arg,
                            "{{ run_id }}",
                        ],
                    )

    def test_get_pyspark_batch_config_notebook_invalid_output_uri_prefix(self):
        """Tests invalid, slash-only, or whitespace-bucket outputUriPrefix raises ValueError."""
        for invalid_prefix in (
            "gs://",
            "gs:///",
            "gs:///outputs",
            "gs://   ",
            "gs://   /outputs",
            "gs://my bucket/outputs",
            "gs://{{ params.bucket }}/out/",
            "{{ params.output_uri }}",
            "https://storage.googleapis.com/bucket/out",
        ):
            with self.subTest(invalid_prefix=invalid_prefix):
                action = type(
                    "obj",
                    (object,),
                    {
                        "type": "notebook",
                        "filename": "gs://src-bucket/my_analysis.ipynb",
                        "archives": [],
                        "py_files": [],
                        "params": None,
                        "output_uri_prefix": invalid_prefix,
                    },
                )
                with self.assertRaisesRegex(
                    ValueError, "Invalid GCS output URI prefix"
                ):
                    util.get_pyspark_batch_config(
                        action, "gs://wrapper/run_notebook.py"
                    )

    def test_get_pyspark_batch_config_notebook_missing_wrapper_uri_raises(self):
        """Tests notebook action without wrapper_uri raises ValueError."""
        action = type(
            "obj",
            (object,),
            {
                "type": "notebook",
                "filename": "gs://src-bucket/my_analysis.ipynb",
                "archives": [],
                "py_files": [],
                "params": None,
            },
        )
        for wrapper_uri in (None, ""):
            with self.subTest(wrapper_uri=wrapper_uri):
                with self.assertRaisesRegex(
                    ValueError, "wrapper_uri must be provided"
                ):
                    util.get_pyspark_batch_config(action, wrapper_uri)

    def test_get_pyspark_batch_config_script(self):
        """Tests batch config generation for a standard pyspark script action."""
        action = type(
            "obj",
            (object,),
            {
                "type": "pyspark",
                "filename": "gs://bucket/script.py",
                "archives": None,  # Testing the default empty list fallback
                "py_files": [],
                "params": None,
            },
        )

        with patch.dict(os.environ, {"GCS_BUCKET": "example-bucket"}):
            config = util.get_pyspark_batch_config(
                action, "gs://wrapper/run_notebook.py"
            )

            self.assertEqual(
                config["main_python_file_uri"], "gs://bucket/script.py"
            )
            self.assertEqual(config.get("args", []), [])
            self.assertEqual(config["archive_uris"], [])


if __name__ == "__main__":
    unittest.main()
