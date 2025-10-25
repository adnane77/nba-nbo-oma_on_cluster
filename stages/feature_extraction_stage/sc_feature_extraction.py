from common.utils import *
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.sc_merge import ScMerge

class ScFeatureExtraction(FeatureExtraction):
    """
    Subclass for feature extraction specific to Refill entity.

    Args:
        - entity (Refill, optional): An instance of the Refill class. Defaults to Refill().

    Attributes:
        - entity (Refill): An instance of the Refill class.
    """
    
    def __init__(self, sc_dict, entity=ScMerge()):
        """
    Initialize the ScFeatureExtraction class.

    Args:
        - sc_dict (DataFrame): DataFrame containing information about the ScMerge entity.
        - entity (ScMerge, optional): An instance of the ScMerge class. Defaults to ScMerge().

    Attributes:
        - sc_dict (DataFrame): DataFrame containing information about the ScMerge entity.
        - entity (ScMerge): An instance of the ScMerge class.
    """
        super().__init__(entity=entity)
        self.sc_dict = sc_dict

    def extract_sc_features(self, df):
        """
    Extract SC features based on new and origin voice hours, data GB, and amount TTC.

    Args:
        - df (DataFrame): The input DataFrame.

    Returns:
        - DataFrame: The DataFrame with extracted SC features.
    """
        df = (
            df.withColumn(
                self.entity.count_upgrade_voice,
                F.when(F.col(self.entity.new_voice_hours) - F.col(self.entity.origin_voice_hours) > 0, F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                self.entity.count_dowgrade_voice,
                F.when(F.col(self.entity.new_voice_hours) - F.col(self.entity.origin_voice_hours) < 0, F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                self.entity.count_stable_voice,
                F.when(F.col(self.entity.new_voice_hours) - F.col(self.entity.origin_voice_hours) == 0, F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                self.entity.count_upgrade_data,
                F.when(F.col(self.entity.new_data_gb) - F.col(self.entity.origin_data_gb) > 0, F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                self.entity.count_downgrade_data,
                F.when(F.col(self.entity.new_data_gb) - F.col(self.entity.origin_data_gb) < 0, F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                self.entity.count_stable_data,
                F.when(F.col(self.entity.new_data_gb) - F.col(self.entity.origin_data_gb) == 0, F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                self.entity.count_upgrade_price,
                F.when(F.col(self.entity.new_amount_ttc) - F.col(self.entity.origin_amount_ttc) > 0, F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                self.entity.count_downgrade_price,
                F.when(F.col(self.entity.new_amount_ttc) - F.col(self.entity.origin_amount_ttc) < 0, F.lit(1)).otherwise(F.lit(0)))
            .withColumn(
                self.entity.count_stable_price,
                F.when(F.col(self.entity.new_amount_ttc) - F.col(self.entity.origin_amount_ttc) == 0, F.lit(1)).otherwise(F.lit(0)))
        )
        return df
    
    def get_info_from_offer_dict(self, df, sc_dict):
        """
    Get information from the offer dictionary (sc_dict) and join it with the input DataFrame (df).

    Args:
        - df (DataFrame): The input DataFrame.
        - sc_dict (DataFrame): DataFrame containing information about the ScMerge entity.

    Returns:
        - DataFrame: The DataFrame with information from the offer dictionary joined with the input DataFrame.
    """

        df = (
            df.join(sc_dict, on=[(df.origin_code == sc_dict.plan_code)], how='left')
            .withColumnRenamed(self.entity.voice_hours, self.entity.origin_voice_hours)
            .withColumnRenamed(self.entity.data_gb, self.entity.origin_data_gb)
            .withColumnRenamed(self.entity.amount_ttc, self.entity.origin_amount_ttc)
            .drop(sc_dict.plan_code)
            .drop(sc_dict.plan_name)
            .drop(sc_dict.toexcludefromnbanboscope)
            .join(sc_dict, on=[(df.new_code == sc_dict.plan_code)], how='left')
            .withColumnRenamed(self.entity.voice_hours, self.entity.new_voice_hours)
            .withColumnRenamed(self.entity.data_gb, self.entity.new_data_gb)
            .withColumnRenamed(self.entity.amount_ttc, self.entity.new_amount_ttc)
            .drop(sc_dict.plan_code)
            .drop(sc_dict.plan_name)
            .join(sc_dict, on=[(df.plan_code == sc_dict.plan_code)], how='left')
            .drop(sc_dict.plan_code)
            .drop(sc_dict.plan_name)
            .drop(sc_dict.toexcludefromnbanboscope)
        )

        return df

    def create_features_sc_change_latest(self, df, col_MSISDN, col_DATE, msisdn_3M):
        """
    Create features related to the latest ScMerge change for each MSISDN within the specified time window.

    Args:
        - df (DataFrame): The input DataFrame.
        - col_MSISDN (str): Name of the column representing the MSISDN.
        - col_DATE (str): Name of the column representing the date.
        - msisdn_3M (WindowSpec): Window specification for the 3-month time period.

    Returns:
        - DataFrame: The DataFrame with the newly created features.
    """

        w = Window().partitionBy(F.col(col_MSISDN), F.col(self.entity.temp_id_sc_change)).orderBy(F.col(col_DATE))
        df = (
            df.withColumn(
                self.entity.temp_id_sc_change,
                F.sum(F.col(self.entity.is_day_sc_change)).over(Window().partitionBy(F.col(col_MSISDN)).orderBy(F.col(col_DATE))))
            .withColumn(
                self.entity.recency_latest_sc_change_3m,
                F.when((F.sum(F.col(self.entity.is_day_sc_change)).over(msisdn_3M) == 0), None).otherwise(
                    F.count(F.col(self.entity.temp_id_sc_change)).over(w)))
            .withColumn(
                self.entity.delta_voice_latest_sc_change_3m,
                F.sum(F.col(self.entity.delta_voice)).over(w))
            .withColumn(
                self.entity.delta_data_latest_sc_change_3m,
                F.sum(F.col(self.entity.delta_data)).over(w))
            .withColumn(
                self.entity.delta_price_latest_sc_change_3m,
                F.sum(F.col(self.entity.delta_price)).over(w))
        )
        return df

    def execute(self, df):
        """
        Execute the feature extraction process for Refill data.

        Args:
            - df (DataFrame): The input DataFrame.

        Returns:
            - DataFrame: The DataFrame with extracted features.
        """
        df = df.withColumn(self.entity.count_sc_change, F.col(self.entity.is_day_sc_change))
        df = self.get_info_from_offer_dict(df, self.sc_dict)
        df = self.create_features_sum(df=df, main_col=self.entity.count_sc_change, windows=self.minus_windows)
        df = self.extract_sc_features(df)
        df = self.create_features_sum(df=df, main_col=self.entity.count_upgrade_voice, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.count_dowgrade_voice, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.count_stable_voice, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.count_upgrade_data, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.count_downgrade_data, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.count_stable_data, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.count_upgrade_price, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.count_downgrade_price, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.count_stable_price, windows=self.minus_windows)
        df = df.select('*', self.difference(col1=self.entity.new_voice_hours, col2=self.entity.origin_voice_hours).alias(self.entity.delta_voice))
        df = df.select('*', self.difference(col1=self.entity.new_data_gb, col2=self.entity.origin_data_gb).alias(self.entity.delta_data))
        df = df.select('*', self.difference(col1=self.entity.new_amount_ttc, col2=self.entity.origin_amount_ttc).alias(self.entity.delta_price))
        df = self.create_features_sum(df=df, main_col=self.entity.delta_voice, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.delta_data, windows=self.minus_windows)
        df = self.create_features_sum(df=df, main_col=self.entity.delta_price, windows=self.minus_windows)
        df = self.create_features_sc_change_latest(df=df, col_MSISDN=self.entity.msisdn, col_DATE=self.entity.date, msisdn_3M=self.msisdn_3M)
        #TODO: drop columns
        # df = df.drop(*conf.cols_to_drop_by_table["sc_merge"])
        df = self.drop_temp_cols(df)
        return df