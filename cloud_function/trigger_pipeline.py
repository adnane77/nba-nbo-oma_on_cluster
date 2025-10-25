from common.hardcoded import Environment
from google.cloud import storage
import datetime 
import sys

class TriggerPipeline():
    """
    Class to trigger a Cloud Function by uploading a SUCCESS file into a triggering bucket.

    Attributes:
    - trigger (str): Default trigger identifier.
    - trigger_dict (dict): Dictionary mapping pipeline keys to corresponding triggering bucket names.
    - bucket_name (str): Name of the triggering bucket for the specified pipeline.
    """
    trigger = 'trigger'
    
    def __init__(self,key_trigger):
        """
        Initialize TriggerPipeline with the specified triggering key.

        Parameters:
        - key_trigger (str): Key representing the pipeline to trigger.
        """

        self.trigger_dict = {
            'features-engineering' : '{}_{}'.format(self.trigger,Environment.trigger_features_creation_old),
            'prediction-churn': '{}_{}'.format(self.trigger,Environment.trigger_prediction_churn)
            }
        self.bucket_name = self.trigger_dict[key_trigger]
        print('{} : trigger pipeline {}'.format(Environment.today_date, key_trigger))
    
    def main(self):
        
        """
            Trigger cloud function by uploading SUCCESS file into triggering's bucket associated to a pipeline using self.bucket_name of pipeline to trigger.
        """
        # Set up Google Storage
        storage_client = storage.Client()
        bucket = storage_client.bucket(self.bucket_name)

        # Name of file to upload to trigger pipeline
        trigger_path ='_SUCCESS_{}'.format(str(Environment.today_date))  

        name = bucket.blob(trigger_path)
        name.upload_from_string("")
    
if __name__ == "__main__":
    
    pipeline_to_update = sys.argv[1]
   
    TriggerPipeline(pipeline_to_update).main()