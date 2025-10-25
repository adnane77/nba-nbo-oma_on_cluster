from common.utils import *
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.refill import Refill

class RefillFeatureExtraction(FeatureExtraction):
    """
    Subclass for feature extraction specific to Refill entity.

    Args:
        - entity (Refill, optional): An instance of the Refill class. Defaults to Refill().

    Attributes:
        - entity (Refill): An instance of the Refill class.
    """
    
    def __init__(self, entity=Refill()):
        super().__init__(entity=entity)

    def execute(self, df):
        """
        Execute the feature extraction process for Refill data.

        Args:
            - df (DataFrame): The input DataFrame.

        Returns:
            - DataFrame: The DataFrame with extracted features.
        """
        df = df.withColumn(self.entity.volume_refill, F.col(self.entity.refill_amount))
        df = self.is_action(df, col=self.entity.refill_amount, col_new=self.entity.count_refill)
        df = self.create_features_count(df=df, main_col=self.entity.count_refill, windows=self.minus_windows)
        df = self.create_features_count(df=df, main_col=self.entity.volume_refill, windows=self.minus_windows)
        #TODO: drop columns
        # df = df.drop(*conf.cols_to_drop_by_table['refill'])
        df = self.drop_temp_cols(df)
        return df