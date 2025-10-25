from google.cloud import dataproc_v1 as dataproc
from datetime import datetime, timedelta

def preprocessing_temp(event, context):
    submit_workflow()

def submit_workflow():
    project_id = "ojo-data-squad"
    region = "europe-west1"
    parent = "projects/{}/regions/{}".format(project_id, region)
    workflowTemplate = "temp-preprocessing"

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
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/PREPROCESSING/msisdn_base_preproc_ini.py",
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
                "step_id": "msisdn-base-preprocessing",
                "prerequisite_step_ids": [],   
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/PREPROCESSING/traffic_voice_in_preproc_ini.py",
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
                "step_id": "traffic-voice-in-preprocessing",
                "prerequisite_step_ids": ["msisdn-base-preprocessing"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/PREPROCESSING/traffic_voice_out_preproc_ini.py",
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
                "step_id": "traffic-voice-out-preprocessing",
                "prerequisite_step_ids": ["traffic-voice-in-preprocessing"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/PREPROCESSING/traffic_sms_preproc_ini.py",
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
                "step_id": "traffic-sms-preprocessing",
                "prerequisite_step_ids": ["traffic-voice-out-preprocessing"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/PREPROCESSING/traffic_data_preproc_ini.py",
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
                "step_id": "traffic-data-preprocessing",
                "prerequisite_step_ids": ["traffic-sms-preprocessing"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/PREPROCESSING/refill_preproc_ini.py",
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
                "step_id": "refill-preprocessing",
                "prerequisite_step_ids": ["traffic-data-preprocessing"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/PREPROCESSING/sc_complement_preproc_ini.py",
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
                "step_id": "sc-complement-preprocessing",
                "prerequisite_step_ids": ["refill-preprocessing"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/PREPROCESSING/sc_change_preproc_ini.py",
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
                "step_id": "sc-change-preprocessing",
                "prerequisite_step_ids": ["sc-complement-preprocessing"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "gs://nba-nbo-use-cases-repo-develop/workflow-py-files/PREPROCESSING/sc_merge_preproc_ini.py",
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
                "step_id": "sc-merge-preprocessing",
                "prerequisite_step_ids": ["sc-change-preprocessing"],    
            },
            ],
        "placement": {
            "managed_cluster": {
                "cluster_name": "preprocessing",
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