import argparse
from typing import Dict
import datetime
import boto3
import yaml
import logging
import os
import json

logging.basicConfig(level=logging.INFO)


class DeployEmrJobs:
    ENV = ""

    def __init__(self):
        self.logger = logging.getLogger("Deploy-EMR-Jobs")

        self.dynamodb = boto3.resource("dynamodb", region_name="us-west-2")

    def read_config(self):
        try:
            self.logger.info("Reading config file ")
            with open("config/emr_jobs_config.yaml", "r") as file:
                config = yaml.safe_load(file)

            return config
        except Exception as e:
            self.logger.error(e)
            raise e

    def parse_config(self, config: list):
        try:
            json_string = json.dumps(config)
            json_string = json_string.replace("{ENV}", self.ENV)
            config = json.loads(json_string)

            return config
        except Exception as e:
            self.logger.error(f"Error in parsing the config file - error- {e}")

    def insert_conf(self, config: Dict):

        dict = {
            "job_id": f"{config['Job_name']}_{self.ENV}",
            "name": config["Job_name"],
            "description": "pyspark job for emr stack",
            "job_type": "pyspark",
            "job_args": config,
            "status": "active",
            "deployment_ts": str(datetime.datetime.utcnow()),
        }

        self.logger.info(f"Inserting records : {dict}")

        dynamodbtable = self.dynamodb.Table(f"etl_job_{self.ENV}")

        dynamodbtable.put_item(Item=dict)

    def deploy(self):

        parser = argparse.ArgumentParser(
            description="Deploy jobs to emr cluster - config/emr_jobs_config"
        )
        parser.add_argument(
            "--environment", required=True, help="Deployment environment"
        )
        args = parser.parse_args()

        self.ENV = args.environment

        job_config = self.parse_config(self.read_config())

        self.logger.info(job_config)

        for job in job_config["Jobs"]:
            self.insert_conf(job)

        self.logger.info("Successfully inserted records into dynamodb")


if __name__ == "__main__":
    app = DeployEmrJobs()

    app.deploy()
