from google.cloud import dataproc_v1 as dataproc
from datetime import datetime, timedelta

def create_prediction_churn_temp(event, context):
    """
    Entry point for creating and submitting a Dataproc workflow for prediction churn.

    Parameters:
    - event: The event triggering the function.
    - context: The context in which the function is executed.
    """
    submit_workflow()

def submit_workflow():
    """
    Submit a Dataproc workflow for predicting churn.

    This function sets up a Dataproc workflow template with multiple PySpark jobs,
    configures a Dataproc cluster, and submits the workflow for execution.

    Note: Make sure to customize the project_id, region, and other parameters accordingly.

    Returns:
    None
    """
    project_id = "ojo-data-squad"
    region = "europe-west1"
    parent = "projects/{}/regions/{}".format(project_id, region)
    workflowTemplate = "temp-create-prediction-churn"

    workflow_template_client = dataproc.WorkflowTemplateServiceClient(
        client_options={"api_endpoint": f"{region}-dataproc.googleapis.com:443"}
    )

    print("Hello world")
    # gcs_path = "gs://nba-nbo-use-cases-repo-code-refactor-clem"
    gcs_path = "gs://nba-nbo-use-cases-repo-code-refactor"

    template = {
        "jobs":
        [   

            {
                "pyspark_job": {
                    "main_python_file_uri": "{}/data_preparation/churn_campaign.py".format(gcs_path),
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "{}/needed.zip".format(gcs_path),
                    ],
                    "args": [
                        'regular_previous','True'
                    ],
                },   
                "step_id": "predict_churn_v2",
                # "prerequisite_step_ids": ['predict_churn_v2'], 
            },    
            {
                "pyspark_job": {
                    "main_python_file_uri": "{}/data_preparation/churn_campaign.py".format(gcs_path),
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "{}/needed.zip".format(gcs_path),
                    ],
                    "args": [
                        'regular',''
                    ],
                },   
                "step_id": "predict_churn_v2_2",
                "prerequisite_step_ids": ['predict_churn_v2'], 
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "{}/data_preparation/churn_campaign.py".format(gcs_path),
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "{}/needed.zip".format(gcs_path),
                    ],
                    "args": [
                        'yoxo',''
                    ],
                },   
                "step_id": "predict_churn_v2_2_yoxo",
                "prerequisite_step_ids": ['predict_churn_v2_2'], 
            },   

            {
               "pyspark_job": {
                    "main_python_file_uri": "{}/data_preparation/merge_churn_list.py".format(gcs_path),
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "{}/needed.zip".format(gcs_path),
                    ],
                    "args": [
                    ],
                },   
                "step_id": "merge_list",
                "prerequisite_step_ids": ['predict_churn_v2_2'],   
            },       
            ],
        "placement": {
            "managed_cluster": {
                "cluster_name": "create-prediction-churn",
                "config": {
                    "gce_cluster_config": {
                        "service_account": "nba-nbo-dataproc@ojo-data-squad.iam.gserviceaccount.com",
                        "service_account_scopes": [
                            "https://www.googleapis.com/auth/pubsub",
                            "https://www.googleapis.com/auth/devstorage.read_write"
                        ],
                        "zone_uri": "europe-west1-c",
                        "metadata": {},
                        "subnetwork_uri": "defult",
                        "internal_ip_only" : True,
                        "shielded_instance_config" :{               
                            "enable_secure_boot"         : True,
                            "enable_vtpm"                 : True,
                            "enable_integrity_monitoring" : True
                        }
                    },
                    "master_config": {
                        "num_instances": 1,
                        "machine_type_uri": "c2-standard-16",
                        "disk_config": {
                            "boot_disk_type": "pd-standard",
                            "boot_disk_size_gb": 1000,
                            "num_local_ssds": 0,
                        },
                    },
                    "worker_config": {
                        "num_instances": 3,
                        "machine_type_uri": "c2-standard-16",
                        "disk_config": {
                            "boot_disk_type": "pd-standard",
                            "boot_disk_size_gb": 1000,
                            "num_local_ssds": 0,
                        },
                    },
                    "software_config": {
                        "image_version": "2.0.45-debian10",
                        "properties": {},
                        "optional_components": [],
                    },
                    "secondary_worker_config": {
                        "num_instances": 3,
                        "is_preemptible": True,
                    },
                    "autoscaling_config": {
                        "policy_uri": "projects/ojo-data-squad/regions/europe-west1/autoscalingPolicies/policy-upto10"
                    },
                },
            }
        },
    }


    operation = workflow_template_client.instantiate_inline_workflow_template(
    parent=parent, template=template
    )
    # operation.result()
    # Output a success message.
    print("Workflow ran successfully.")