from google.cloud import dataproc_v1 as dataproc

def preprocessing(event, context):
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
    # gcp_path point to develop repo, use master when pipeline run succesfully
    # gcs_path = "gs://nba-nbo-use-cases-repo" # master branch     
    gcs_path = "gs://nba-nbo-use-cases-repo-develop" # develop branch
    preproc_path = 'workflow-py-files/PREPROCESSING'

    template = {
        "jobs":
        [

            {
                "pyspark_job": {
                    "main_python_file_uri": "{}/{}/preproc_msisdn_base.py".format(gcs_path,preproc_path),
                    "properties": {
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "{}/src/conf.zip".format(gcs_path),
                    ],
                    "args": [
                    ],
                },   
                "step_id": "preproc_msisdn_base",
                # "prerequisite_step_ids": ["preproc_"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "{}/{}/preproc_sc.py".format(gcs_path,preproc_path),
                    "properties": {
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "{}/src/conf.zip".format(gcs_path),
                    ],
                    "args": [
                    ],
                },   
                "step_id": "preproc_sc",
                "prerequisite_step_ids": ["preproc_msisdn_base"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "{}/{}/preproc_traffic.py".format(gcs_path,preproc_path),
                    "properties": {
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "{}/src/conf.zip".format(gcs_path,preproc_path),
                    ],
                    "args": [
                    ],
                },   
                "step_id": "preproc_traffic",
                "prerequisite_step_ids": ["preproc_msisdn_base"],    
            },
            # TODO to add to cloud function in gcp -> find how to linked source of code of cloud function in gcp to git
            {
                "pyspark_job": {
                    "main_python_file_uri": "{}/{}/preproc_refill.py".format(gcs_path,preproc_path),
                    "properties": {
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "{}/src/conf.zip".format(gcs_path,preproc_path),
                    ],
                    "args": [
                    ],
                },   
                "step_id": "preproc_refill",
                "prerequisite_step_ids": ["preproc_msisdn_base"],    
            },
            {
                "pyspark_job": {
                    "main_python_file_uri": "{}/{}/adm_first_detected.py".format(gcs_path,preproc_path),
                    "properties": {
                        "spark.driver.memory": "12g",
                        "spark.executor.memory": "12g",
                    },
                    "python_file_uris": [
                        "{}/src/conf.zip".format(gcs_path),
                    ],
                    "args": [
                    ],
                },   
                "step_id": "preproc_adm",
                "prerequisite_step_ids": ["preproc_msisdn_base"],    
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