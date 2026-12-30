"""Test module for classes and methods in trigger_codeocean_pipeline_job"""

import json
import unittest
from unittest.mock import MagicMock, patch

from codeocean.computation import DataAssetsRunParam, RunParams
from codeocean.error import Error
from pydantic import ValidationError
from requests import HTTPError

from aind_data_upload_utils.trigger_codeocean_pipeline_job import (
    JobSettings,
    TriggerCodeOceanPipelineJob,
)

PIPELINE_ID = "pipeline-123"
SECRET_NAME = "example/codeocean/pipeline_tokens"
DOMAIN = "https://codeocean.example.com"
RUN_PARAMS = {"data_assets": [{"id": "asset-456", "mount": "behavior"}]}


def make_settings(**kwargs) -> JobSettings:
    """Make JobSettings with example values."""
    settings = {
        "codeocean_domain": DOMAIN,
        "secret_name": SECRET_NAME,
        "pipeline_id": PIPELINE_ID,
        "run_params": RUN_PARAMS,
    }
    settings.update(kwargs)
    return JobSettings(**settings)


class TestJobSettings(unittest.TestCase):
    """Tests for JobSettings class"""

    def test_class_constructor(self):
        """Tests that job settings can be constructed from serialized json."""
        job_settings = make_settings()
        deserialized_settings = job_settings.model_validate_json(
            job_settings.model_dump_json()
        )
        self.assertEqual(job_settings, deserialized_settings)

    def test_default_run_params(self):
        """Tests run_params defaults to an empty dict."""
        job_settings = JobSettings(
            codeocean_domain=DOMAIN,
            secret_name=SECRET_NAME,
            pipeline_id=PIPELINE_ID,
        )
        self.assertEqual(dict(), job_settings.run_params)

    def test_run_params_with_ids(self):
        """Tests run_params can't set the pipeline or capsule id."""
        for key in ["pipeline_id", "capsule_id"]:
            with self.subTest(key=key):
                with self.assertRaises(ValidationError) as e:
                    make_settings(run_params={key: "other-789"})
                self.assertIn(f"run_params.{key}", str(e.exception))


class TestTriggerCodeOceanPipelineJob(unittest.TestCase):
    """Tests for TriggerCodeOceanPipelineJob class"""

    @patch("boto3.client")
    def test_get_token(self, mock_boto_client: MagicMock):
        """Tests the token for the pipeline is read from the secret."""
        mock_client = mock_boto_client.return_value
        mock_client.get_secret_value.return_value = {
            "SecretString": json.dumps(
                {PIPELINE_ID: "token-abc", "other": "token-def"}
            )
        }
        job = TriggerCodeOceanPipelineJob(job_settings=make_settings())
        self.assertEqual("token-abc", job.get_token())
        mock_boto_client.assert_called_once_with("secretsmanager")
        mock_client.get_secret_value.assert_called_once_with(
            SecretId=SECRET_NAME
        )

    @patch("boto3.client")
    def test_get_token_missing(self, mock_boto_client: MagicMock):
        """Tests an error is raised if the secret has no token."""
        mock_client = mock_boto_client.return_value
        mock_client.get_secret_value.return_value = {
            "SecretString": json.dumps({"other": "token-def"})
        }
        job = TriggerCodeOceanPipelineJob(job_settings=make_settings())
        with self.assertRaises(KeyError) as e:
            job.get_token()
        self.assertIn(PIPELINE_ID, str(e.exception))
        self.assertNotIn("token-def", str(e.exception))

    @patch("aind_data_upload_utils.trigger_codeocean_pipeline_job.CodeOcean")
    @patch.object(TriggerCodeOceanPipelineJob, "get_token")
    def test_run_job(self, mock_get_token: MagicMock, mock_co: MagicMock):
        """Tests the pipeline is triggered with the run params."""
        mock_get_token.return_value = "token-abc"
        mock_client = mock_co.return_value
        mock_client.computations.run_capsule.return_value = MagicMock(
            id="comp-001", state="initializing"
        )
        job = TriggerCodeOceanPipelineJob(job_settings=make_settings())
        with self.assertLogs(level="INFO") as captured:
            computation = job.run_job()
        self.assertEqual("comp-001", computation.id)
        mock_co.assert_called_once_with(domain=DOMAIN, token="token-abc")
        mock_client.computations.run_capsule.assert_called_once_with(
            RunParams(
                pipeline_id=PIPELINE_ID,
                data_assets=[
                    DataAssetsRunParam(id="asset-456", mount="behavior")
                ],
            )
        )
        self.assertIn("comp-001", captured.output[-1])
        self.assertNotIn("token-abc", "".join(captured.output))

    @patch("aind_data_upload_utils.trigger_codeocean_pipeline_job.CodeOcean")
    @patch.object(TriggerCodeOceanPipelineJob, "get_token")
    def test_run_job_error(
        self, mock_get_token: MagicMock, mock_co: MagicMock
    ):
        """Tests a Code Ocean error is raised with its message."""
        mock_get_token.return_value = "token-abc"
        mock_client = mock_co.return_value
        response = MagicMock(status_code=400)
        response.json.return_value = {"message": "Invalid pipeline"}
        mock_client.computations.run_capsule.side_effect = Error(
            HTTPError("400 Client Error", response=response)
        )
        job = TriggerCodeOceanPipelineJob(job_settings=make_settings())
        with self.assertRaises(Error) as e:
            job.run_job()
        self.assertEqual(400, e.exception.status_code)
        self.assertIn("Invalid pipeline", str(e.exception))


if __name__ == "__main__":
    unittest.main()
