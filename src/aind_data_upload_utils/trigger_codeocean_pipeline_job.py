"""
Module to trigger a Code Ocean pipeline with the Code Ocean SDK. The token
for the pipeline is read from AWS Secrets Manager.
"""

import argparse
import json
import logging
import sys

import boto3
from codeocean import CodeOcean
from codeocean.computation import Computation, RunParams
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings


class JobSettings(BaseSettings):
    """Job settings for TriggerCodeOceanPipelineJob"""

    codeocean_domain: str = Field(
        ..., description="Code Ocean domain, e.g. https://codeocean.org"
    )
    secret_name: str = Field(
        ...,
        description=(
            "AWS Secrets Manager secret that maps pipeline ids to the tokens "
            "used to trigger them."
        ),
    )
    pipeline_id: str = Field(..., description="Code Ocean pipeline id.")
    run_params: dict = Field(
        default=dict(),
        description=(
            "Other Code Ocean RunParams fields, such as data_assets, "
            "parameters, and named_parameters."
        ),
    )

    @field_validator("run_params")
    @classmethod
    def check_run_params(cls, run_params: dict) -> dict:
        """Set the pipeline with pipeline_id, not in run_params."""
        for key in ["pipeline_id", "capsule_id"]:
            if key in run_params:
                raise ValueError(
                    f"Set pipeline_id instead of run_params.{key}."
                )
        return run_params


class TriggerCodeOceanPipelineJob:
    """Job to trigger a Code Ocean pipeline."""

    def __init__(self, job_settings: JobSettings):
        """
        Class constructor for TriggerCodeOceanPipelineJob.

        Parameters
        ----------
        job_settings: JobSettings
        """
        self.job_settings = job_settings

    def get_token(self) -> str:
        """
        Read the token for the pipeline_id from AWS Secrets Manager. Uses
        the AWS credentials and region (AWS_DEFAULT_REGION) from the
        environment.

        Raises
        ------
        KeyError
          If the secret has no token for the pipeline_id.
        """
        response = boto3.client("secretsmanager").get_secret_value(
            SecretId=self.job_settings.secret_name
        )
        tokens = json.loads(response["SecretString"])
        pipeline_id = self.job_settings.pipeline_id
        if pipeline_id not in tokens:
            raise KeyError(
                f"No token for pipeline {pipeline_id} in "
                f"{self.job_settings.secret_name}."
            )
        return tokens[pipeline_id]

    def run_job(self) -> Computation:
        """Trigger the pipeline and return the Code Ocean computation."""
        settings = self.job_settings
        run_params = RunParams.from_dict(
            {**settings.run_params, "pipeline_id": settings.pipeline_id}
        )
        client = CodeOcean(
            domain=settings.codeocean_domain, token=self.get_token()
        )
        logging.info(f"Triggering pipeline with {run_params}")
        computation = client.computations.run_capsule(run_params)
        logging.info(
            f"Started computation {computation.id} with state "
            f"{computation.state}"
        )
        return computation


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
    main_job = TriggerCodeOceanPipelineJob(job_settings=main_job_settings)
    main_job.run_job()
