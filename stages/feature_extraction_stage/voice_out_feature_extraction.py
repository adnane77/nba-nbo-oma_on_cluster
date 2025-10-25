from common.utils import *
from common.hardcoded import FeatureExtraction as conf
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.voice_out import VoiceOut

class VoiceOutFeatureExtraction(FeatureExtraction):
    """
    Feature extraction process for Voice In-Out traffic.

    Args:
        - voice_in (DataFrame): DataFrame containing voice in traffic data.
        - voice_out (DataFrame): DataFrame containing voice out traffic data.
        - entity (VoiceInOut, optional): The entity for feature extraction (default is VoiceInOut).

    Attributes:
        - voice_in (DataFrame): DataFrame containing voice in traffic data.
        - voice_out (DataFrame): DataFrame containing voice out traffic data.
    """
    
    def __init__(self, entity=VoiceOut()):
        super().__init__(entity=entity)

    def execute(self, df):
        """
        Execute the VoiceInOutFeatureExtraction process on the input DataFrame.

        Args:
            - df (DataFrame, optional): The input DataFrame on which the feature extraction will be performed. Defaults to None.

        Returns:
            - DataFrame: The resulting DataFrame after feature extraction.
        """
        df = df.select('*', self.calc_sum(self.entity.columns_count).alias(self.entity.count_traffic_voice_out))
        df = self.create_features_count(df=df, main_col=self.entity.count_traffic_voice_out, windows=self.minus_windows)
        df = df.select('*', self.calc_sum(self.entity.columns_dur).alias(self.entity.dur_traffic_voice_out))
        df = self.create_features_count(df=df, main_col=self.entity.dur_traffic_voice_out, windows=self.minus_windows, count_col=self.entity.count_traffic_voice_out)
        df = self.no_action(df=df, col=self.entity.count_traffic_voice_out, col_new=self.entity.days_no_traffic_voice_out)
        df = self.create_features_count(df=df, main_col=self.entity.days_no_traffic_voice_out, windows=self.minus_windows, no_action=True)
        df = self.identify_streaks(df, self.entity.msisdn, self.entity.msisdn, no_action_col=self.entity.days_no_traffic_voice_out)
        df = self.create_features_count_consec(df, main_col=self.entity.days_no_traffic_voice_out, streak_col=conf.temp_streak_counter_0, minus_windows=self.minus_windows)
        # df = df.drop(*conf.cols_to_drop_by_table['traffic_voice_out'])
        df = self.drop_temp_cols(df)
        return df