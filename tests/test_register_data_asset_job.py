"""Test module for classes and methods in register_data_asset_job"""

import json
import unittest
from unittest.mock import MagicMock, mock_open, patch

from pydantic import ValidationError
from requests import HTTPError

from aind_data_upload_utils.register_data_asset_job import (
    JobSettings,
    RegisterDataAssetJob,
    TimeoutHTTPAdapter,
)

S3_LOCATION = "s3://example/123456_2026-01-01_00-00-00"
RECORD = {"_id": "abc-123", "other_identifiers": {"Code Ocean": ["co-456"]}}


class TestJobSettings(unittest.TestCase):
    """Tests for JobSettings class"""

    def test_class_constructor(self):
        """Tests that job settings can be constructed from serialized json."""
        job_settings = JobSettings(
            s3_location=S3_LOCATION,
            docdb_host="example.com",
            output_file="output.json",
        )
        deserialized_settings = job_settings.model_validate_json(
            job_settings.model_dump_json()
        )
        self.assertEqual(job_settings, deserialized_settings)
        self.assertEqual("v2", job_settings.docdb_version)

    def test_invalid_s3_location(self):
        """Tests that s3_location must be an s3 url."""
        with self.assertRaises(ValidationError):
            JobSettings(
                s3_location="/allen/aind/stage/data",
                docdb_host="example.com",
                output_file="output.json",
            )


class TestTimeoutHTTPAdapter(unittest.TestCase):
    """Tests for TimeoutHTTPAdapter class"""

    @patch("requests.adapters.HTTPAdapter.send")
    def test_send_default_timeout(self, mock_send: MagicMock):
        """Tests the default timeout is used when none is set."""
        adapter = TimeoutHTTPAdapter(timeout=5)
        adapter.send(MagicMock())
        self.assertEqual(5, mock_send.call_args.kwargs["timeout"])

    @patch("requests.adapters.HTTPAdapter.send")
    def test_send_explicit_timeout(self, mock_send: MagicMock):
        """Tests an explicit timeout is kept."""
        adapter = TimeoutHTTPAdapter(timeout=5)
        adapter.send(MagicMock(), timeout=1)
        self.assertEqual(1, mock_send.call_args.kwargs["timeout"])


class TestRegisterDataAssetJob(unittest.TestCase):
    """Tests for RegisterDataAssetJob class"""

    def setUp(self):
        """Create a job and a mock DocDB client."""
        self.job = RegisterDataAssetJob(
            job_settings=JobSettings(
                s3_location=S3_LOCATION,
                docdb_host="example.com",
                output_file="output.json",
                poll_interval=1,
                timeout=10,
            )
        )
        self.client = MagicMock()

    def test_create_session(self):
        """Tests the session mounts the retry and timeout adapter."""
        session = self.job._create_session()
        adapter = session.get_adapter("https://example.com")
        self.assertIsInstance(adapter, TimeoutHTTPAdapter)
        self.assertEqual(60, adapter.timeout)
        self.assertEqual(5, adapter.max_retries.total)
        session.close()

    @patch("aind_data_upload_utils.register_data_asset_job.MetadataDbClient")
    def test_create_client(self, mock_client: MagicMock):
        """Tests the client uses the host, version and session."""
        session = MagicMock()
        self.job._create_client(session)
        mock_client.assert_called_once_with(
            host="example.com", version="v2", session=session
        )

    def test_get_record(self):
        """Tests the record is looked up by location."""
        self.client.retrieve_docdb_records.return_value = [RECORD]
        self.assertEqual(RECORD, self.job._get_record(self.client))
        self.client.retrieve_docdb_records.assert_called_once_with(
            filter_query={"location": S3_LOCATION},
            projection={"_id": 1, "other_identifiers": 1},
            limit=1,
        )

    def test_get_record_none(self):
        """Tests None is returned when no record exists."""
        self.client.retrieve_docdb_records.return_value = []
        self.assertIsNone(self.job._get_record(self.client))

    def test_register_asset(self):
        """Tests a new location is registered."""
        self.client.retrieve_docdb_records.return_value = []
        self.client.register_asset.return_value = {"status": "ok"}
        with self.assertLogs(level="INFO") as captured:
            self.job.register_asset(self.client)
        self.client.register_asset.assert_called_once_with(
            s3_location=S3_LOCATION
        )
        self.assertIn("Register asset response", captured.output[-1])

    def test_register_asset_already_registered(self):
        """Tests a warning is logged when the location is registered."""
        self.client.retrieve_docdb_records.return_value = [RECORD]
        with self.assertLogs(level="WARNING") as captured:
            self.job.register_asset(self.client)
        self.client.register_asset.assert_not_called()
        self.assertIn("already registered", captured.output[0])

    def test_register_asset_http_error(self):
        """Tests the HTTP status and body are logged and the error raised."""
        self.client.retrieve_docdb_records.return_value = []
        response = MagicMock(status_code=500, text="Internal error")
        self.client.register_asset.side_effect = HTTPError(response=response)
        with self.assertLogs(level="ERROR") as captured:
            with self.assertRaises(HTTPError):
                self.job.register_asset(self.client)
        self.assertIn("HTTP Status 500", captured.output[0])
        self.assertIn("Internal error", captured.output[0])

    @patch("aind_data_upload_utils.register_data_asset_job.sleep")
    def test_wait_for_codeocean_id(self, mock_sleep: MagicMock):
        """Tests polling continues until the Code Ocean id appears."""
        self.client.retrieve_docdb_records.side_effect = [
            [],
            [{"_id": "abc-123", "other_identifiers": None}],
            [RECORD],
        ]
        with self.assertLogs(level="INFO"):
            ids = self.job.wait_for_codeocean_id(self.client)
        self.assertEqual(
            {"docdb_id": "abc-123", "codeocean_asset_id": "co-456"}, ids
        )
        self.assertEqual(2, mock_sleep.call_count)

    @patch("aind_data_upload_utils.register_data_asset_job.monotonic")
    @patch("aind_data_upload_utils.register_data_asset_job.sleep")
    def test_wait_for_codeocean_id_timeout(
        self, mock_sleep: MagicMock, mock_monotonic: MagicMock
    ):
        """Tests a TimeoutError is raised when no id appears in time."""
        mock_monotonic.side_effect = [0, 5, 11]
        self.client.retrieve_docdb_records.return_value = []
        with self.assertLogs(level="INFO"):
            with self.assertRaises(TimeoutError):
                self.job.wait_for_codeocean_id(self.client)
        self.assertEqual(1, mock_sleep.call_count)

    @patch(
        "aind_data_upload_utils.register_data_asset_job.open",
        new_callable=mock_open,
    )
    def test_write_output(self, mock_file: MagicMock):
        """Tests the s3_location and ids are written as json."""
        ids = {"docdb_id": "abc-123", "codeocean_asset_id": "co-456"}
        with self.assertLogs(level="INFO"):
            self.job.write_output(ids)
        mock_file.assert_called_once_with("output.json", "w")
        written = "".join(
            c.args[0] for c in mock_file.return_value.write.call_args_list
        )
        self.assertEqual(
            {"s3_location": S3_LOCATION, **ids}, json.loads(written)
        )

    @patch.object(RegisterDataAssetJob, "write_output")
    @patch.object(RegisterDataAssetJob, "_create_client")
    def test_run_job(
        self, mock_create_client: MagicMock, mock_write_output: MagicMock
    ):
        """Tests the job registers, waits, and writes the output."""
        mock_create_client.return_value = self.client
        self.client.retrieve_docdb_records.side_effect = [[], [RECORD]]
        with self.assertLogs(level="INFO"):
            self.job.run_job()
        self.client.register_asset.assert_called_once()
        mock_write_output.assert_called_once_with(
            {"docdb_id": "abc-123", "codeocean_asset_id": "co-456"}
        )

    @patch.object(RegisterDataAssetJob, "write_output")
    @patch.object(RegisterDataAssetJob, "_create_session")
    @patch.object(RegisterDataAssetJob, "_create_client")
    def test_run_job_closes_session_on_error(
        self,
        mock_create_client: MagicMock,
        mock_create_session: MagicMock,
        mock_write_output: MagicMock,
    ):
        """Tests the session is closed and no output written on error."""
        mock_create_client.return_value = self.client
        self.client.retrieve_docdb_records.side_effect = ValueError("boom")
        with self.assertRaises(ValueError):
            self.job.run_job()
        mock_create_session.return_value.close.assert_called_once()
        mock_write_output.assert_not_called()


if __name__ == "__main__":
    unittest.main()
