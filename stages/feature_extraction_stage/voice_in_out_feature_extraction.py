from common.utils import *
from common.hardcoded import FeatureExtraction as conf
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.voice_in_out import VoiceInOut

class VoiceInOutFeatureExtraction(FeatureExtraction):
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
    
    def __init__(self, voice_in, voice_out, entity=VoiceInOut()):
        super().__init__(entity=entity)
        self.voice_in = voice_in
        self.voice_out = voice_out

    def in_out_join(self,df_in,df_out):
        """
        Join voice in and voice out DataFrames based on MSISDN and date.

        Args:
            - df_in (DataFrame): DataFrame containing voice in traffic data.
            - df_out (DataFrame): DataFrame containing voice out traffic data.

        Returns:
            - DataFrame: The joined DataFrame containing both voice in and voice out data.
        """
        df_in = df_in.drop(F.col(self.entity.activ_date))
        df_out = df_out.drop(F.col(self.entity.activ_date))
        
        df_in = (
            df_in.withColumnRenamed(self.entity.msisdn, self.entity.msisdn_in)
            .withColumnRenamed(self.entity.date, self.entity.date_in)
            .withColumnRenamed(self.entity.year, self.entity.year_in)
            .withColumnRenamed(self.entity.month, self.entity.month_in)
            .withColumnRenamed(self.entity.day, self.entity.day_in)
        )

        df = (
            df_out.join(
                df_in,
                [df_out.msisdn == df_in.msisdn_in,
                df_out.date == df_in.date_in],
                "outer")
            .withColumn(self.entity.msisdn,
                        F.when(F.col(self.entity.msisdn).isNull(), F.col(self.entity.msisdn_in)).otherwise(F.col(self.entity.msisdn)))
            .withColumn(self.entity.date,
                        F.when(F.col(self.entity.date).isNull(), F.col(self.entity.date_in)).otherwise(F.col(self.entity.date)))
            .drop(df_in.msisdn_in)
            .drop(df_in.date_in)
        )
        df = ( df.withColumn(self.entity.day,F.dayofmonth(df.date))
                .withColumn(self.entity.month,F.month(df.date))
                .withColumn(self.entity.year,F.year(df.date))
        )
        return df

    def execute(self,df=None):
        """
        Execute the VoiceInOutFeatureExtraction process on the input DataFrame.

        Args:
            - df (DataFrame, optional): The input DataFrame on which the feature extraction will be performed. Defaults to None.

        Returns:
            - DataFrame: The resulting DataFrame after feature extraction.
        """
        df_in_out = self.in_out_join(df_in=self.voice_in,df_out=self.voice_out)
        df_in_out = self.create_features_count(main_col=self.entity.count_traffic_voice, df=df_in_out, windows=self.minus_windows, ftype='in/out')
        df_in_out = self.create_features_count(main_col=self.entity.dur_traffic_voice, df=df_in_out, windows=self.minus_windows, ftype='in/out', count_col=self.entity.count_traffic_voice)
        df_in_out = self.no_action(df=df_in_out, col=self.entity.count_traffic_voice, col_new=self.entity.days_no_traffic_voice)
        df_in_out = self.create_features_count(df=df_in_out, main_col=self.entity.days_no_traffic_voice, windows=self.minus_windows, no_action=True)
        df_in_out = self.identify_streaks(df_in_out, self.entity.msisdn, self.entity.date, no_action_col=self.entity.days_no_traffic_voice)
        df_in_out = self.create_features_count_consec(df_in_out, main_col=self.entity.days_no_traffic_voice, streak_col=conf.temp_streak_counter_0, minus_windows=self.minus_windows)
        df_in_out = self.in_vs_out(df_in_out, main_col=self.entity.count_traffic_voice, windows=self.minus_windows)
        df_in_out = self.in_vs_out(df_in_out, main_col=self.entity.dur_traffic_voice, windows=self.minus_windows)
        # df_in_out = df_in_out.drop(*conf.cols_to_drop_by_table['traffic_voice_in_out'])
        # TODO: drop columns
        df_in_out = self.drop_temp_cols(df_in_out)
        return df_in_out