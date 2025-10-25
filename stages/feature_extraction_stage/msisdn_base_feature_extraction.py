from common.utils import *
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.msisdn_base import MsisdnBase

class MsisdnBaseFeatureExtraction(FeatureExtraction):
    """
    Subclass for feature extraction specific to MsisdnBase entity.

    Args:
        - entity (MsisdnBase, optional): An instance of the MsisdnBase class. Defaults to MsisdnBase().

    Attributes:
        - entity (MsisdnBase): An instance of the MsisdnBase class.
    """
    
    def __init__(self, entity=MsisdnBase()):
        super().__init__(entity=entity)

    def create_msisdn_features(self, df, msisdn_3M, w, w1, w2):
        """
        Create additional features related to MSISDN data.

        Args:
            - df (DataFrame): The input DataFrame.
            - msisdn_3M (WindowSpec): A window specification for a 3-month period.
            - w (WindowSpec): A window specification for ordering by MSISDN and date.
            - w1 (WindowSpec): A window specification for a 3-month period starting from suspensions.
            - w2 (WindowSpec): A window specification for a 3-month period starting from rehabilitations.

        Returns:
            - DataFrame: The DataFrame with the newly created features.
        """
        df = (
            df.withColumn(
                self.entity.id_susp,
                F.sum(F.col(self.entity.becomes_susp_s01)).over(w))
            .withColumn(
                self.entity.days_since_last_susp_s01_3m,
                F.when(F.sum(F.col(self.entity.becomes_susp_s01)).over(msisdn_3M) == 0, None).otherwise(
                    F.count(F.col(self.entity.id_susp)).over(w1)))
            .withColumn(
                self.entity.becomes_rehab_s01,
                F.when((F.col(self.entity.start_streak) == 1) & (F.col(self.entity.status) == "REHAB_S01"), F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                self.entity.id_rehab,
                F.sum(F.col(self.entity.becomes_rehab_s01)).over(w))
            .withColumn(
                self.entity.days_since_last_rehab_s01_3m,
                F.when(F.sum(F.col(self.entity.becomes_rehab_s01)).over(msisdn_3M) == 0, None).otherwise(
                    F.count(F.col(self.entity.id_rehab)).over(w2)))
            .withColumn(
                self.entity.count_susp_s01_3m,
                F.sum(F.col(self.entity.becomes_susp_s01)).over(msisdn_3M))
            .withColumn(
                self.entity.count_susp_s01_2m,
                F.sum(F.col(self.entity.becomes_susp_s01)).over(self.msisdn_2M))
            .withColumn(
                self.entity.count_susp_s01_1m,
                F.sum(F.col(self.entity.becomes_susp_s01)).over(self.msisdn_1M))
            .withColumn(
                self.entity.count_susp_s01_all,
                F.sum(F.col(self.entity.becomes_susp_s01)).over(w))

        ).drop(self.entity.id_susp).drop(self.entity.id_rehab)
        return df
    
    def __get_status(self, df):
        """
        Assign binary indicators based on the status of MSISDN data.

        Args:
            - df (DataFrame): The input DataFrame.

        Returns:
            - DataFrame: The DataFrame with additional status indicator columns.
        """
        df = (df.withColumn(self.entity.is_susp_s01, F.when(F.col(self.entity.status) == 'SUSP_S01', 1).otherwise(0))
              .withColumn(self.entity.is_susp_s03, F.when(F.col(self.entity.status) == 'SUSP_S03', 1).otherwise(0))
              .withColumn(self.entity.is_rehab_s01, F.when(F.col(self.entity.status) == 'REHAB_S01', 1).otherwise(0))
              .withColumn(self.entity.is_rehab_s03, F.when(F.col(self.entity.status) == 'REHAB_S03', 1).otherwise(0))
              .withColumn(self.entity.is_activ, F.when(F.col(self.entity.status) == 'ACTIV', 1).otherwise(0))
              .withColumn(self.entity.is_resil, F.when(F.col(self.entity.status) == 'RESIL', 1).otherwise(0))
              )
        return df

    def create_temporary_streaks(self, df, w, w3):
        """
        Create temporary streak-related features.

        Args:
            - df (DataFrame): The input DataFrame.
            - w (WindowSpec): A window specification for ordering by MSISDN and date.
            - w3 (WindowSpec): A window specification for ordering by MSISDN and temporary cumulative sum.

        Returns:
            - DataFrame: The DataFrame with temporary streak-related features.
        """

        df = (
            df.withColumn(
                self.entity.temp_is_susp_s01_d1,
                F.lag(F.col(self.entity.is_susp_s01), 1).over(w).cast('int'))
            .withColumn(
                self.entity.temp_cum_sum_day_susp_s01_d1,                                  
                F.sum(1 - F.col(self.entity.temp_is_susp_s01_d1)).over(w))
            .withColumn(
                self.entity.temp_consec_days_susp_s01,
                -1 + F.count(self.entity.temp_cum_sum_day_susp_s01_d1).over(w3))
            .withColumn(
                self.entity.temp_consec_days_susp_s01,
                F.when(F.col(self.entity.temp_consec_days_susp_s01) < 0, F.lit(0)).otherwise(F.col(self.entity.temp_consec_days_susp_s01)))
        )
        return df
    # TODO to test
    def create_features_count_consec(self, df, main_col, streak_col, minus_windows):
        """
        Create features based on consecutive counts.

        Args:
            - df (DataFrame): The input DataFrame.
            - main_col (str): The main column for which to calculate consecutive counts.
            - streak_col (Column): The column containing streak information.
            - minus_windows (dict): A dictionary of window specifications for consecutive count calculations.

        Returns:
            - DataFrame: The DataFrame with features based on consecutive counts.
        """
        for wname, window in minus_windows.items():
            df = df.withColumn(f"MAX_CONSEC_{main_col}_{wname}", F.max(streak_col).over(window['window']))
            df = df.withColumn(f"MIN_CONSEC_{main_col}_{wname}", F.min(streak_col).over(window['window']))
        df = self.evol(df=df, main_col=main_col, windows=minus_windows, prefix='MAX_CONSEC', ef='vs')
        df = self.evol(df=df, main_col=main_col, windows=minus_windows, prefix='MIN_CONSEC', ef='vs')
        return df

    def execute(self, df):
        """
        Execute the feature extraction process for MsisdnBase data.

        Args:
            - df (DataFrame): The input DataFrame.

        Returns:
            - DataFrame: The DataFrame with extracted features.
        """
        # self.df_ACTIV_date = Utils.df_activation_date(df)# TODO: delete
        df = self.__get_status(df=df)
        w = Window().partitionBy(F.col(self.entity.msisdn)).orderBy(F.col(self.entity.date))
        w1 = Utils.define_msisdn_window_past([self.entity.msisdn, self.entity.id_susp], self.entity.date, 90, 0)
        w2 = Utils.define_msisdn_window_past([self.entity.msisdn, self.entity.id_rehab], self.entity.date, 90, 0)
        w3 = Window().partitionBy(F.col(self.entity.msisdn), F.col(self.entity.temp_cum_sum_day_susp_s01_d1)).orderBy(F.col(self.entity.date))
        df = self.create_msisdn_features(df=df,  msisdn_3M=self.msisdn_3M, w=w, w1=w1, w2=w2)
        df = self.create_features_count(self.entity.is_susp_s01,df,self.minus_windows)
        df = self.create_temporary_streaks(df=df, w=w, w3=w3)
        df = self.create_features_count_consec(df,self.entity.is_susp_s01, self.entity.temp_consec_days_susp_s01, self.minus_windows)
        df = self.drop_temp_cols(df)
        return df 
