from entities.sc_merge import ScMerge
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from common.utils import *
from common.hardcoded import SC_conf

class ScMergePreprocessing(Preprocessing):
    """
    Class for performing preprocessing on merged SC Complement and SC Change entity data.

    This class inherits from the Preprocessing base class and provides specific preprocessing logic for merged SC Complement and SC Change data.
    It includes methods to merge the SC Complement and SC Change DataFrames, add columns for SC preprocessing, and generate the base DataFrame with all days for each MSISDN.

    Attributes:
        - sc_complement_df: DataFrame containing SC Complement data.
        - sc_change_df: DataFrame containing SC Change data.
        - entity: An instance of the ScMerge entity representing the merged SC Complement and SC Change data.

    Methods:
        - __init__(self, sc_complement, sc_change, entity=ScMerge()): Initialize the ScMergePreprocessing object with SC Complement and SC Change DataFrames and an ScMerge entity instance.
        - merge_sc_complement_and_sc_change(self, complement_df, change_df, col_MSISDN, col_DATE): Merge SC Complement and SC Change DataFrames based on the specified MSISDN and date columns.
        - add_columns_sc_preproc(self, df, col_MSISDN, col_DATE): Add columns for SC preprocessing, including change index, plan codes, and plan names before and after changes.
        - execute(self, df=None): Execute the preprocessing for merged SC Complement and SC Change data, including merging DataFrames and creating a base DataFrame with all days for each MSISDN.
    """
    def __init__(self, sc_complement, sc_change, entity=ScMerge()):
        super().__init__(entity)
        self.sc_complement_df = sc_complement
        self.sc_change_df = sc_change

    def merge_sc_complement_and_sc_change(self, complement_df, change_df, col_MSISDN, col_DATE):
        """
        Merge SC Complement and SC Change DataFrames based on the specified MSISDN and date columns.

        Args:
            - complement_df: DataFrame containing SC Complement data.
            - change_df: DataFrame containing SC Change data.
            - col_MSISDN: The name of the MSISDN column used for merging.
            - col_DATE: The name of the date column used for merging.

        Returns:
            - df: The merged DataFrame with SC Complement and SC Change data.
        """
        change_df = (
            change_df.withColumnRenamed(col_MSISDN, self.entity.msisdn_change)
            .withColumnRenamed(col_DATE, self.entity.date_change)
        )
        conditions = [(complement_df.msisdn == change_df.msisdn_change),
                      (complement_df.date == change_df.date_change)]
        df = (
            complement_df.join(change_df, on=conditions,how='left')
            .drop(*[self.entity.msisdn_change, self.entity.date_change])
        )
        return df
    
    def add_columns_sc_preproc(self, df, col_MSISDN, col_DATE):
        """
        Add columns for SC preprocessing, including change index, plan codes, and plan names before and after changes.

        Args:
            - df: The DataFrame containing SC Complement and SC Change data.
            - col_MSISDN: The name of the MSISDN column used for preprocessing.
            - col_DATE: The name of the date column used for preprocessing.

        Returns:
            - df: The DataFrame with added columns for SC preprocessing.
        """
        w_p = Utils.w_unbounded_preceding_v1(col_MSISDN, col_DATE)
        w_f = Utils.w_unbounded_following(col_MSISDN, col_DATE)

        df = (
            df.fillna(0, subset=[self.entity.is_day_sc_change])
            .withColumn(
                self.entity.change_index,
                F.sum(F.col(self.entity.is_day_sc_change)).over(Window().partitionBy(F.col(col_MSISDN)).orderBy(col_DATE)))
            .withColumn(
                self.entity.plan_code_before_change,
                F.first(F.col(self.entity.origin_code), True).over(w_f))
            .withColumn(
                self.entity.plan_name_before_change,
                F.first(F.col(self.entity.origin_name), True).over(w_f))
            .withColumn(
                self.entity.plan_code_after_change,
                F.last(F.col(self.entity.new_code), True).over(w_p))
            .withColumn(
                self.entity.plan_name_after_change,
                F.last(F.col(self.entity.new_name), True).over(w_p))
            .withColumn(
                self.entity.plan_code,
                F.when(~F.col(self.entity.plan_code_after_change).isNull(),
                       F.col(self.entity.plan_code_after_change))
                .otherwise(F.when(~F.col(self.entity.plan_code_before_change).isNull(),
                                  F.col(self.entity.plan_code_before_change))
                           .otherwise(F.col(self.entity.code_plan))))
            .withColumn(
                self.entity.plan_name,
                F.when(~F.col(self.entity.plan_name_after_change).isNull(),
                       F.col(self.entity.plan_name_after_change))
                .otherwise(F.when(~F.col(self.entity.plan_name_before_change).isNull(),
                                  F.col(self.entity.plan_name_before_change))
                           .otherwise(F.col(self.entity.plan_tarifaire))))
        )
        return df


    def execute(self, df=None):
        """
        Execute the preprocessing for merged SC Complement and SC Change data, including merging DataFrames and creating a base DataFrame with all days for each MSISDN.

        Args:
            - df: Not used for this method. (Optional)

        Returns:
            - sc_merge: The preprocessed DataFrame with merged SC Complement and SC Change data, including the base DataFrame with all days for each MSISDN.
        """
        sc_merge = self.merge_sc_complement_and_sc_change(self.sc_complement_df, self.sc_change_df, col_MSISDN=SC_conf.sc_merge_MSISDN, col_DATE=SC_conf.sc_merge_DATE)
        sc_merge = self.add_columns_sc_preproc(sc_merge, col_MSISDN=SC_conf.sc_merge_MSISDN, col_DATE=SC_conf.sc_merge_DATE)
        sc_merge = self.get_base_all_days(sc_merge)
        return sc_merge