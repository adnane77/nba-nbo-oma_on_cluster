from common.utils import *
from common.hardcoded import FeatureExtraction as conf
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.traffic_sms import TrafficSms

class TrafficSmsFeatureExtraction(FeatureExtraction):
    
    def __init__(self,entity=TrafficSms()):
        super().__init__(entity=entity)


    def execute(self, df):
        """
    Execute the feature extraction process for the TrafficSms entity.

    Args:
        - df (DataFrame): The input DataFrame.

    Returns:
        - DataFrame: The DataFrame with the newly extracted features.
    """
        df = df.withColumn(self.entity.count_traffic_sms_out, F.col(self.entity.nbr_out))
        df = df.withColumn(self.entity.count_traffic_sms_in, F.col(self.entity.nbr_in))
        df = self.create_features_count(main_col=self.entity.count_traffic_sms_out, df=df, windows=self.minus_windows)
        df = self.create_features_count(main_col=self.entity.count_traffic_sms_in, df=df, windows=self.minus_windows)
        df = self.no_action(df=df, col=self.entity.nbr_out, col_new=self.entity.days_no_traffic_sms_out)
        df = self.no_action(df=df, col=self.entity.nbr_in, col_new=self.entity.days_no_traffic_sms_in)
        df = self.create_features_count(df=df, main_col=self.entity.days_no_traffic_sms_out, windows=self.minus_windows, no_action=True)
        df = self.create_features_count(df=df, main_col=self.entity.days_no_traffic_sms_in, windows=self.minus_windows, no_action=True)
        df = self.identify_streaks(df=df, col_MSISDN=self.entity.msisdn, col_DATE=self.entity.date, no_action_col=self.entity.days_no_traffic_sms_out)
        df = self.create_features_count_consec(df, main_col=self.entity.days_no_traffic_sms_out, streak_col=conf.temp_streak_counter_0, minus_windows=self.minus_windows)
        df = self.identify_streaks(df=df, col_MSISDN=self.entity.msisdn, col_DATE=self.entity.date, no_action_col=self.entity.days_no_traffic_sms_in)
        df = self.create_features_count_consec(df, main_col=self.entity.days_no_traffic_sms_in, streak_col=conf.temp_streak_counter_0, minus_windows=self.minus_windows)
        df = self.create_features_count(main_col=self.entity.count_traffic_sms, df=df, windows=self.minus_windows, ftype='in/out')
        df = self.no_action(df=df, col=self.entity.count_traffic_sms, col_new=self.entity.days_no_traffic_sms)
        df = self.create_features_count(main_col=self.entity.days_no_traffic_sms, df=df, windows=self.minus_windows, no_action=True)
        df = self.identify_streaks(df=df, col_MSISDN=self.entity.msisdn, col_DATE=self.entity.date, no_action_col=self.entity.days_no_traffic_sms)
        df = self.create_features_count_consec(df=df, main_col=self.entity.days_no_traffic_sms, streak_col=conf.temp_streak_counter_0, minus_windows=self.minus_windows)
        df = self.in_vs_out(df=df, main_col=self.entity.count_traffic_sms, windows=self.minus_windows)
        # TODO: drop columns
        # df = df.drop(*conf.cols_to_drop_by_table['traffic_sms'])
        df = self.drop_temp_cols(df)
        return df