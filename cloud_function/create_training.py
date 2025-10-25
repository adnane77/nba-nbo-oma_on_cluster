from google.cloud import dataproc_v1 as dataproc
from datetime import datetime, timedelta

def create_training_temp(event, context):
    """
    Entry point for creating and submitting a Dataproc workflow for creating a training set.

    Parameters:
    - event: The event triggering the function.
    - context: The context in which the function is executed.
    """
    submit_workflow()

def submit_workflow():
    """
    Submit a Dataproc workflow for creating a training set.

    This function sets up a Dataproc workflow template with a PySpark job,
    configures a Dataproc cluster, and submits the workflow for execution.

    Note: Make sure to customize the project_id, region, and other parameters accordingly.

    Returns:
    None
    """
    project_id = "ojo-data-squad"
    region = "europe-west1"
    parent = "projects/{}/regions/{}".format(project_id, region)
    workflowTemplate = "temp-create-training"

    workflow_template_client = dataproc.WorkflowTemplateServiceClient(
        client_options={"api_endpoint": f"{region}-dataproc.googleapis.com:443"}
    )

    print("Hello world")
    gcs_path = "gs://nba-nbo-use-cases-repo-code-refactor"
    # gcs_path = "gs://nba-nbo-use-cases-repo-code-refactor-clem"

    template = {
        "jobs":
        [   
            {
                "pyspark_job": {
                    "main_python_file_uri": "{}/data_preparation/create_label_churn.py".format(gcs_path),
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
                "step_id": "create-training-set", 

            },      
          
            ],
        "placement": {
            "managed_cluster": {
                "cluster_name": "create-training",
                "config": {
                    "gce_cluster_config": {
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