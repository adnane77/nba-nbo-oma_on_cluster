from common.utils import *
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.voice_in import VoiceIn

class VoiceInPreprocessing(Preprocessing):
    """
    A class for preprocessing VoiceIn data.

    Parameters:
    - entity (VoiceIn): The entity representing VoiceIn data.

    Methods:
    - execute: Executes the preprocessing steps on the VoiceIn data.
    """

    def __init__(self, entity=VoiceIn()):
        super().__init__(entity)
        
    def execute(self, df=None):
        """
        Executes the preprocessing steps on the VoiceIn data.

        Args:
        - df (DataFrame): The input DataFrame containing VoiceIn data.

        Returns:
        - DataFrame: The preprocessed DataFrame with base all days.
        """
        df = self.get_base_all_days(df)
        return df
