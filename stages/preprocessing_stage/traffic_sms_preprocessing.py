from common.utils import *
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.traffic_sms import TrafficSms

class TrafficSmsPreprocessing(Preprocessing):
    """
    A class for preprocessing traffic SMS data.

    Parameters:
    - entity (TrafficSms): The entity representing traffic SMS data.

    Methods:
    - execute: Executes the preprocessing steps on the traffic SMS data.
    """

    def __init__(self, entity=TrafficSms()):
        super().__init__(entity)
        
    def execute(self, df=None):
        """
        Executes the preprocessing steps on the traffic SMS data.

        Args:
        - df (DataFrame): The input DataFrame containing traffic SMS data.

        Returns:
        - DataFrame: The preprocessed DataFrame with base all days.
        """
        df = self.get_base_all_days(df)
        return df
