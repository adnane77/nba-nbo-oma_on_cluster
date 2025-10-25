from common.utils import *
from common.hardcoded import FeatureExtraction as conf
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.traffic_data import TrafficData

class TrafficDataFeatureExtraction(FeatureExtraction):
    
    def __init__(self, entity=TrafficData()):
        super().__init__(entity=entity)

    def execute(self, df):
        """
    Execute the feature extraction process for the TrafficData entity.

    Args:
        - df (DataFrame): The input DataFrame.

    Returns:
        - DataFrame: The DataFrame with the newly extracted features.
    """
        df = df.withColumn(self.entity.volume_traffic_data, F.col(self.entity.volume_data))
        df = self.create_features_count(main_col=self.entity.volume_traffic_data, df=df, windows=self.minus_windows)
        df = self.no_action(df=df, col=self.entity.volume_traffic_data, col_new=self.entity.days_no_traffic_data, threshold=0.001)
        df = self.create_features_count(main_col=self.entity.days_no_traffic_data, df=df, windows=self.minus_windows, no_action=True)
        df = self.identify_streaks(df=df, col_MSISDN=self.entity.msisdn, col_DATE=self.entity.date, no_action_col=self.entity.days_no_traffic_data)
        df = self.create_features_count_consec(df=df, main_col=self.entity.days_no_traffic_data, streak_col=conf.temp_streak_counter_0, minus_windows=self.minus_windows)
        # #TODO: drop columns
        # df = df.drop(*conf.cols_to_drop_by_table['traffic_data'])
        df = self.drop_temp_cols(df)
        return df