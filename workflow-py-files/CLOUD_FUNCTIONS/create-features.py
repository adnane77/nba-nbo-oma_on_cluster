from google.cloud import dataproc_v1 as dataproc
from datetime import datetime, timedelta

def feature_creation_temp(event, context):
    submit_workflow()

def submit_workflow():
    project_id = "ojo-data-squad"
    region = "europe-west1"
    parent = "projects/{}/regions/{}".format(project_id, region)
    workflowTemplate = "temp-feature-creation"

    workflow_template_client = dataproc.WorkflowTemplateServiceClient(
        client_options={"api_endpoint": f"{region}-dataproc.googleapis.com:443"}
    )

    print("Hello world")
    gcs_path = "gs://nba-nbo-oma-repo"

    template = {
        "jobs":
        [
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/DATASET_CREATION/FEATURES/traffic_voice_in_features.py",
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "gs://nba-nbo-use-cases-repo-develop/src/conf.zip",
                    ],
                    "args": [
                    ],
                },   
                "step_id": "traffic-voice-in-features",
                "prerequisite_step_ids": [],   
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/DATASET_CREATION/FEATURES/traffic_voice_out_features.py",
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "gs://nba-nbo-use-cases-repo-develop/src/conf.zip",
                    ],
                    "args": [
                    ],
                },   
                "step_id": "traffic-voice-out-features",
                "prerequisite_step_ids": ["traffic-voice-in-features"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/DATASET_CREATION/FEATURES/join_traffic_voice_in_out.py",
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "gs://nba-nbo-use-cases-repo-develop/src/conf.zip",
                    ],
                    "args": [
                    ],
                },   
                "step_id": "join-traffic-voice-in-out",
                "prerequisite_step_ids": ["traffic-voice-out-features"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/DATASET_CREATION/FEATURES/traffic_voice_in_out_features.py",
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "gs://nba-nbo-use-cases-repo-develop/src/conf.zip",
                    ],
                    "args": [
                    ],
                },   
                "step_id": "traffic-voice-in-out-features",
                "prerequisite_step_ids": ["join-traffic-voice-in-out"],   
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/DATASET_CREATION/FEATURES/traffic_sms_features.py",
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "gs://nba-nbo-use-cases-repo-develop/src/conf.zip",
                    ],
                    "args": [
                    ],
                },   
                "step_id": "traffic-sms-features",
                "prerequisite_step_ids": ["traffic-voice-in-out-features"],   
            },              
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/DATASET_CREATION/FEATURES/traffic_data_features.py",
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "gs://nba-nbo-use-cases-repo-develop/src/conf.zip",
                    ],
                    "args": [
                    ],
                },   
                "step_id": "traffic-data-features",
                "prerequisite_step_ids": ["traffic-sms-features"],   
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/DATASET_CREATION/FEATURES/refill_features.py",
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "gs://nba-nbo-use-cases-repo-develop/src/conf.zip",
                    ],
                    "args": [
                    ],
                },   
                "step_id": "refill-features",
                "prerequisite_step_ids": ["trafic-data-features"],   
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/DATASET_CREATION/FEATURES/sc_features.py",
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "gs://nba-nbo-use-cases-repo-develop/src/conf.zip",
                    ],
                    "args": [
                    ],
                },   
                "step_id": "sc-features",
                "prerequisite_step_ids": ["refill-features"],   
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/DATASET_CREATION/FEATURES/msisdn_base_features.py",
                    "properties": {
                        # "spark.submit.deployMode": "cluster"
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "gs://nba-nbo-use-cases-repo-develop/src/conf.zip",
                    ],
                    "args": [
                    ],
                },   
                "step_id": "msisdn-base-features",
                "prerequisite_step_ids": ["sc-features"],   
            },
            ],
        "placement": {
            "managed_cluster": {
                "cluster_name": "feature-creation",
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