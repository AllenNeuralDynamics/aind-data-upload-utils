"""
Module to register a data asset to DocDB and Code Ocean, wait for the Code
Ocean data asset id, and write the result to a json file.
"""

import argparse
import json
import logging
import sys
from pathlib import Path
from time import monotonic, sleep
from typing import Optional, Union

from aind_data_access_api.document_db import MetadataDbClient
from pydantic import Field
from pydantic_settings import BaseSettings
from requests import HTTPError, Session
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

# Request retry settings, the same as create_docdb_session in aind-airflow-dags
RETRY = Retry(
    total=5,
    connect=3,
    read=3,
    status=3,
    backoff_factor=10,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET", "POST"],
)
REQUEST_TIMEOUT = 60


class JobSettings(BaseSettings):
    """Job settings for RegisterDataAssetJob"""

    s3_location: str = Field(
        ...,
        pattern=r"^s3://.+",
        description="S3 location of the uploaded data asset.",
    )
    docdb_host: str = Field(..., description="Host of the DocDB API gateway.")
    docdb_version: str = Field(
        default="v2", description="Version of the DocDB API."
    )
    output_file: Union[Path, str] = Field(
        ...,
        description=(
            "Json file to write the DocDB record id and Code Ocean data "
            "asset id to."
        ),
    )
    poll_interval: float = Field(
        default=30,
        description="Seconds to wait between checks for the Code Ocean id.",
    )
    timeout: float = Field(
        default=1800,
        description="Seconds to wait for the Code Ocean id before failing.",
    )


class TimeoutHTTPAdapter(HTTPAdapter):
    """HTTPAdapter that applies a default timeout to every request."""

    def __init__(self, *args, timeout: float, **kwargs):
        """
        Class constructor for TimeoutHTTPAdapter.

        Parameters
        ----------
        timeout : float
          Timeout in seconds applied to requests that don't set one.
        """
        self.timeout = timeout
        super().__init__(*args, **kwargs)

    def send(self, request, **kwargs):
        """Send the request with the default timeout if none is set."""
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = self.timeout
        return super().send(request, **kwargs)


class RegisterDataAssetJob:
    """Job to register a data asset and wait for its Code Ocean id."""

    def __init__(self, job_settings: JobSettings):
        """
        Class constructor for RegisterDataAssetJob.

        Parameters
        ----------
        job_settings: JobSettings
        """
        self.job_settings = job_settings

    def _create_session(self) -> Session:
        """Create a requests Session with retries and a default timeout."""
        adapter = TimeoutHTTPAdapter(
            max_retries=RETRY, timeout=REQUEST_TIMEOUT
        )
        session = Session()
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    def _create_client(self, session: Session) -> MetadataDbClient:
        """
        Create a DocDB client. Requests are signed with the AWS credentials
        and region (AWS_DEFAULT_REGION) from the environment.
        """
        return MetadataDbClient(
            host=self.job_settings.docdb_host,
            version=self.job_settings.docdb_version,
            session=session,
        )

    def _get_record(self, client: MetadataDbClient) -> Optional[dict]:
        """Return the DocDB record for the s3_location, or None."""
        records = client.retrieve_docdb_records(
            filter_query={"location": self.job_settings.s3_location},
            projection={"_id": 1, "other_identifiers": 1},
            limit=1,
        )
        return records[0] if records else None

    def register_asset(self, client: MetadataDbClient) -> None:
        """
        Register the s3_location. Logs a warning and skips the request if a
        DocDB record already exists for it.
        """
        s3_location = self.job_settings.s3_location
        if self._get_record(client) is not None:
            logging.warning(
                f"{s3_location} is already registered. Skipping registration."
            )
            return
        logging.info(f"Registering {s3_location}")
        try:
            response = client.register_asset(s3_location=s3_location)
        except HTTPError as e:
            logging.error(
                f"Error registering {s3_location}: HTTP Status "
                f"{e.response.status_code}. Response Body: {e.response.text}"
            )
            raise
        logging.info(f"Register asset response: {response}")

    def wait_for_codeocean_id(self, client: MetadataDbClient) -> dict:
        """
        Poll DocDB until the record for the s3_location has a Code Ocean id.

        Returns
        -------
        dict
          The DocDB record id and Code Ocean data asset id.

        Raises
        ------
        TimeoutError
          If no Code Ocean id is found within the timeout.
        """
        settings = self.job_settings
        deadline = monotonic() + settings.timeout
        while True:
            record = self._get_record(client)
            if record is not None:
                identifiers = record.get("other_identifiers") or dict()
                codeocean_ids = identifiers.get("Code Ocean") or []
                if codeocean_ids:
                    return {
                        "docdb_id": record["_id"],
                        "codeocean_asset_id": codeocean_ids[0],
                    }
            if monotonic() >= deadline:
                raise TimeoutError(
                    f"No Code Ocean id found for {settings.s3_location} "
                    f"after {settings.timeout} seconds."
                )
            logging.info(
                f"Waiting {settings.poll_interval} seconds for the Code "
                f"Ocean id for {settings.s3_location}"
            )
            sleep(settings.poll_interval)

    def write_output(self, ids: dict) -> None:
        """Write the s3_location and ids to the output_file as json."""
        output = {"s3_location": self.job_settings.s3_location, **ids}
        with open(self.job_settings.output_file, "w") as f:
            json.dump(output, f, indent=2)
        logging.info(f"Wrote {output} to {self.job_settings.output_file}")

    def run_job(self) -> None:
        """Register the asset, wait for its Code Ocean id, write the ids."""
        session = self._create_session()
        try:
            client = self._create_client(session)
            self.register_asset(client)
            ids = self.wait_for_codeocean_id(client)
        finally:
            session.close()
        self.write_output(ids)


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
    main_job = RegisterDataAssetJob(job_settings=main_job_settings)
    main_job.run_job()
