"""Test module for classes and methods in sanity_check_job"""

import unittest
from unittest.mock import MagicMock, patch

from pydantic import ValidationError

from aind_data_upload_utils.sanity_check_job import JobSettings, SanityCheckJob

S3_LOCATION = "s3://example/123456_2026-01-01_00-00-00"


class TestJobSettings(unittest.TestCase):
    """Tests for JobSettings class"""

    def test_class_constructor(self):
        """Tests that job settings can be constructed from serialized json."""
        job_settings = JobSettings(
            metadata_dir="metadata", s3_location=S3_LOCATION
        )
        deserialized_settings = job_settings.model_validate_json(
            job_settings.model_dump_json()
        )
        self.assertEqual(job_settings, deserialized_settings)
        self.assertIn("data_description.json", job_settings.required_files)
        self.assertFalse(job_settings.skip_s3_check)
        self.assertFalse(job_settings.skip_metadata_check)

    def test_invalid_s3_location(self):
        """Tests that s3_location must be a top-level folder in a bucket."""
        for s3_location in [
            "/allen/aind/stage/data",
            "s3://example",
            "s3://example/a/b",
        ]:
            with self.assertRaises(ValidationError, msg=s3_location):
                JobSettings(metadata_dir="metadata", s3_location=s3_location)


class TestSanityCheckJob(unittest.TestCase):
    """Tests for SanityCheckJob class"""

    def setUp(self):
        """Create a job with a trailing slash on the s3_location."""
        self.job = SanityCheckJob(
            job_settings=JobSettings(
                metadata_dir="metadata", s3_location=f"{S3_LOCATION}/"
            )
        )

    @patch("aind_data_upload_utils.sanity_check_job.boto3.client")
    def test_check_s3_location(self, mock_client: MagicMock):
        """Tests no error is raised when the s3_location is empty."""
        mock_s3 = mock_client.return_value
        mock_s3.list_objects_v2.return_value = {"KeyCount": 0}
        with self.assertLogs(level="INFO") as captured:
            self.job.check_s3_location()
        mock_s3.list_objects_v2.assert_called_once_with(
            Bucket="example", Prefix="123456_2026-01-01_00-00-00/", MaxKeys=1
        )
        mock_s3.close.assert_called_once()
        self.assertIn("does not exist yet", captured.output[0])

    @patch("aind_data_upload_utils.sanity_check_job.boto3.client")
    def test_check_s3_location_exists(self, mock_client: MagicMock):
        """Tests an error is raised when the s3_location has objects."""
        mock_s3 = mock_client.return_value
        mock_s3.list_objects_v2.return_value = {"KeyCount": 1}
        with self.assertRaises(FileExistsError) as e:
            self.job.check_s3_location()
        self.assertEqual(f"{S3_LOCATION} already exists!", str(e.exception))
        mock_s3.close.assert_called_once()

    @patch("aind_data_upload_utils.sanity_check_job.CheckMetadataJob")
    @patch.object(SanityCheckJob, "check_s3_location")
    def test_run_job(
        self, mock_check_s3: MagicMock, mock_check_metadata: MagicMock
    ):
        """Tests the s3 and metadata checks both run."""
        with self.assertLogs(level="INFO") as captured:
            self.job.run_job()
        mock_check_s3.assert_called_once()
        mock_check_metadata.assert_called_once_with(
            job_settings=self.job.job_settings
        )
        mock_check_metadata.return_value.run_job.assert_called_once()
        self.assertIn("Sanity checks finished", captured.output[0])

    @patch("aind_data_upload_utils.sanity_check_job.CheckMetadataJob")
    @patch.object(SanityCheckJob, "check_s3_location")
    def test_run_job_skip_checks(
        self, mock_check_s3: MagicMock, mock_check_metadata: MagicMock
    ):
        """Tests each check can be skipped on its own."""
        settings = self.job.job_settings
        cases = [
            ({"skip_s3_check": True}, False, True),
            ({"skip_metadata_check": True}, True, False),
            (
                {"skip_s3_check": True, "skip_metadata_check": True},
                False,
                False,
            ),
        ]
        for skips, s3_runs, metadata_runs in cases:
            mock_check_s3.reset_mock()
            mock_check_metadata.reset_mock()
            job = SanityCheckJob(
                job_settings=settings.model_copy(update=skips)
            )
            with self.assertLogs(level="WARNING") as captured:
                job.run_job()
            self.assertEqual(s3_runs, mock_check_s3.called, skips)
            self.assertEqual(metadata_runs, mock_check_metadata.called, skips)
            self.assertIn("Skipping", captured.output[0])

    @patch("aind_data_upload_utils.sanity_check_job.CheckMetadataJob")
    @patch.object(SanityCheckJob, "check_s3_location")
    def test_run_job_s3_exists(
        self, mock_check_s3: MagicMock, mock_check_metadata: MagicMock
    ):
        """Tests the metadata check doesn't run if the s3 check fails."""
        mock_check_s3.side_effect = FileExistsError("exists")
        with self.assertRaises(FileExistsError):
            self.job.run_job()
        mock_check_metadata.assert_not_called()


if __name__ == "__main__":
    unittest.main()
