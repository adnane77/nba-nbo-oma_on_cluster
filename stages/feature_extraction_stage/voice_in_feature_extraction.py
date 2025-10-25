from common.utils import *
from common.hardcoded import FeatureExtraction as conf
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.voice_in import VoiceIn

class VoiceInFeatureExtraction(FeatureExtraction):
    
    def __init__(self, entity=VoiceIn()):
        """
    Initialize the VoiceInFeatureExtraction class.

    Args:
        - entity (VoiceIn, optional): An instance of the VoiceIn class. Defaults to VoiceIn().
    """
        super().__init__(entity=entity)

    def execute(self, df):
        """
    Execute the VoiceInFeatureExtraction process on the input DataFrame.

    Args:
        - df (DataFrame): The input DataFrame on which the feature extraction will be performed.

    Returns:
        - DataFrame: The resulting DataFrame after feature extraction.
    """
        df = df.select('*', self.calc_sum(self.entity.columns_count).alias(self.entity.count_traffic_voice_in))
        df = self.create_features_count(df=df, main_col=self.entity.count_traffic_voice_in, windows=self.minus_windows)
        df = df.select('*', self.calc_sum(self.entity.columns_dur).alias(self.entity.dur_traffic_voice_in))
        df = self.create_features_count(df=df, main_col=self.entity.dur_traffic_voice_in, windows=self.minus_windows, count_col=self.entity.count_traffic_voice_in)
        df = self.no_action(df, col=self.entity.count_traffic_voice_in, col_new=self.entity.days_no_traffic_voice_in)
        df = self.create_features_count(df=df, main_col=self.entity.days_no_traffic_voice_in, windows=self.minus_windows, no_action=True)
        df = self.identify_streaks(df, self.entity.msisdn, self.entity.date, no_action_col=self.entity.days_no_traffic_voice_in)
        df = self.create_features_count_consec(df, main_col=self.entity.days_no_traffic_voice_in, streak_col=conf.temp_streak_counter_0, minus_windows=self.minus_windows)
        # df = df.drop(*conf.cols_to_drop_by_table['traffic_voice_in'])
        df = self.drop_temp_cols(df)
        return df