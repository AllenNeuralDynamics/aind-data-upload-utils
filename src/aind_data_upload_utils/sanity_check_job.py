"""
Job to run sanity checks before uploading: the S3 location must not exist
yet, and the metadata files must be present and valid json.
"""

import argparse
import logging
import sys

import boto3
from pydantic import Field

from aind_data_upload_utils.check_metadata_job import (
    CheckMetadataJob,
)
from aind_data_upload_utils.check_metadata_job import (
    JobSettings as CheckMetadataJobSettings,
)


class JobSettings(CheckMetadataJobSettings):
    """Job settings for SanityCheckJob"""

    s3_location: str = Field(
        ...,
        pattern=r"^s3://[^/]+/[^/]+/?$",
        description="S3 location the data will be uploaded to.",
    )
    skip_s3_check: bool = Field(
        default=False,
        description="Skip checking that the S3 location doesn't exist yet.",
    )
    skip_metadata_check: bool = Field(
        default=False, description="Skip checking the metadata files."
    )


class SanityCheckJob:
    """Job to check the S3 location and the metadata files."""

    def __init__(self, job_settings: JobSettings):
        """
        Class constructor for SanityCheckJob.

        Parameters
        ----------
        job_settings: JobSettings
        """
        self.job_settings = job_settings

    def check_s3_location(self) -> None:
        """
        Raise an error if any object already exists under the s3_location.
        Uses the AWS credentials and region from the environment.

        Raises
        ------
        FileExistsError
          If the s3_location already has objects.
        """
        s3_location = self.job_settings.s3_location.rstrip("/")
        bucket, prefix = s3_location.removeprefix("s3://").split("/", 1)
        s3_client = boto3.client("s3")
        try:
            # The trailing slash ignores other folders that share the prefix
            response = s3_client.list_objects_v2(
                Bucket=bucket, Prefix=f"{prefix}/", MaxKeys=1
            )
        finally:
            s3_client.close()
        if response["KeyCount"] != 0:
            raise FileExistsError(f"{s3_location} already exists!")
        logging.info(f"{s3_location} does not exist yet.")

    def run_job(self) -> None:
        """Check the S3 location, then the metadata files, unless skipped."""
        if self.job_settings.skip_s3_check:
            logging.warning("Skipping the S3 location check.")
        else:
            self.check_s3_location()
        if self.job_settings.skip_metadata_check:
            logging.warning("Skipping the metadata files check.")
        else:
            CheckMetadataJob(job_settings=self.job_settings).run_job()
        logging.info("Sanity checks finished.")


if __name__ == "__main__":
    sys_args = sys.argv[1:]
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "-j",
        "--job-settings",
        required=False,
        type=str,
        help=(
            r"""
            Instead of init args the job settings can optionally be passed in
            as a json string in the command line.
            """
        ),
    )
    cli_args = parser.parse_args(sys_args)
    main_job_settings = JobSettings.model_validate_json(cli_args.job_settings)
    main_job = SanityCheckJob(job_settings=main_job_settings)
    main_job.run_job()
