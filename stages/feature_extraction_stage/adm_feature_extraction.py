from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.adm import Adm
from common.utils import *

class AdmFeatureExtraction(FeatureExtraction):
    """
    Class representing a feature extraction stage for a specific entity 'Adm' in a data processing pipeline.

    Attributes:
        - entity (Adm, optional): An instance of the 'Adm' entity class to be used for feature extraction.
                                 Defaults to an instance of the Adm class.

    Methods:
        - __init__(self, entity=Adm()): Constructor method to initialize the AdmFeatureExtraction instance.
        - get_upgrade_downgrade_features(self, df): Method to calculate upgrade and downgrade features for the DataFrame.
        - execute(self, df=None): Method to execute the feature extraction logic on a DataFrame.

    Example:
        # Create an instance of AdmFeatureExtraction
        adm_extractor = AdmFeatureExtraction()
        # Execute feature extraction on a DataFrame
        extracted_df = adm_extractor.execute(input_df)
    """

    def __init__(self, entity=Adm()):
        """
        Constructor method to initialize the AdmFeatureExtraction instance.

        Args:
            - entity (Adm, optional): An instance of the 'Adm' entity class to be used for feature extraction.
                                    Defaults to an instance of the Adm class.
        """
        super().__init__(entity=entity)

    def get_upgrade_downgrade_features(self, df):
        """
        Method to calculate upgrade and downgrade features for the DataFrame.

        Args:
            - df (DataFrame): The input DataFrame on which the features are to be calculated.

        Returns:
            - DataFrame: The DataFrame with calculated upgrade and downgrade features.
        """
        for comp_col in self.entity.comparable_features:
            df = df.withColumn(f'first_{comp_col}', F.first(comp_col).over(self.msisdn_3M))
            df = df.withColumn(f'last_{comp_col}', F.last(comp_col).over(self.msisdn_3M))
            df = df.withColumn(f'EVOL_{comp_col}', self.change(f'first_{comp_col}', f'last_{comp_col}')).drop(f'first_{comp_col}', f'last_{comp_col}')
        return df

    def execute(self, df=None):
        """
        Method to execute the feature extraction logic on a DataFrame.

        Args:
            - df (DataFrame, optional): The input DataFrame to be processed. Defaults to None.

        Returns:
            - DataFrame: The output DataFrame after executing the feature extraction logic.
        """
        df = self.get_upgrade_downgrade_features(df)
        return df
