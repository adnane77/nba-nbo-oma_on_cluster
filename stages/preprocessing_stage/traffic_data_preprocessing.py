from common.utils import *
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.traffic_data import TrafficData

class TrafficDataPreprocessing(Preprocessing):
    """
    A class for preprocessing traffic data.

    Parameters:
    - entity (TrafficData): The entity representing traffic data.

    Methods:
    - execute: Executes the preprocessing steps on the traffic data.
    """

    def __init__(self, entity=TrafficData()):
        super().__init__(entity)
    
    def execute(self, df=None):
        """
        Executes the preprocessing steps on the traffic data.

        Args:
        - df (DataFrame): The input DataFrame containing traffic data.

        Returns:
        - DataFrame: The preprocessed DataFrame with base all days.
        """
        df = self.get_base_all_days(df)
        return df
