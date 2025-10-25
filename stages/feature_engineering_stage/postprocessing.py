from common.utils import *
from common.hardcoded import PostProcessing as conf, MSISDN_base as base_conf
from stages.feature_engineering_stage.postprocessing_main import PostProcessingMain
import datetime
from entities.feature_store import FeatureStore
import re


class PostProcessing(PostProcessingMain):
    """
    Abstract class representing a post-processing stage in a data processing pipeline.

    Attributes:
        - stage_type (str): A string representing the type of the post-processing stage.
        - entity (FeatureStore): An instance of the FeatureStore class used for the post-processing.

    Methods:
        - __init__(self, entity=FeatureStore()): Constructor method to initialize the PostProcessingMain instance.
        - change(self, col1, col2): Method to calculate the relative change between two columns in a DataFrame.
        - execute(self, df=None): Abstract method to execute the post-processing stage on a DataFrame.

    Example:
        # Create a subclass of PostProcessingMain
        class MyPostProcessingStage(PostProcessingMain):
            def execute(self, df=None):
                # Implement the post-processing logic here
                return processed_df
    """

    def __init__(self, extra_cols, *args):
        """
        Constructor method to initialize the PostProcessingMain instance.

        Args:
            - entity (FeatureStore, optional): An instance of the FeatureStore class used for the post-processing. Defaults to FeatureStore().
        """
        super().__init__(*args)
        self.extra_cols = extra_cols

    def fillna(self, df):
        """
            Fill null values in specified columns based on the difference in days between two dates.

            Parameters:
            - df (pyspark.sql.DataFrame): The PySpark DataFrame to be processed.

            Returns:
            pyspark.sql.DataFrame: The DataFrame with null values filled in the specified columns.

            Notes:
            This function fills null values in the DataFrame columns specified by the configuration
            parameter `conf.days_no_traffic_cols`. The filling is done based on the difference in days
            between two dates - the date column specified by `conf.date` and the maximum of the date column
            specified by `conf.activ_date` and the beginning date specified by `base_conf.begin_date`.

        """
        # Rename duplicate columns
        df = rename_duplicate_columns(df)
        # Drop duplicated date
        regex_pattern = "date_.*"
        df = df.drop(*[c for c in df.columns if re.match(regex_pattern, c)])

        for col, period in conf.days_no_traffic_cols:
            df = df.withColumn(
                col,
                F.when(F.col(col).isNull(),
                       F.datediff(F.date_add(F.col(conf.date), period),
                                  F.greatest(F.col(conf.activ_date),
                                             F.lit(
                                                 datetime.datetime.strptime(base_conf.begin_date, '%Y-%m-%d').date()))))
                .otherwise(F.col(col)))

        for col1, col2 in conf.max_days_no_traffic_cols:
            df = df.withColumn(
                'EVOL_' + col1 + '_vs' + col2[-4:],
                self.change(col2, col1))

        df = df.fillna(0, subset=conf.cols_to_fillna_0)
        df = df.fillna(1, subset=conf.cols_to_fillna_1)
        # df = df.fillna(90, subset=conf.cols_to_fillna_90)
        # df = df.fillna(60, subset=conf.cols_to_fillna_60)
        df = df.fillna(30, subset=conf.cols_to_fillna_30)
        df = df.fillna(0, subset=self.extra_cols)
        return df

    def cast_cols_to_int(self, df):
        """
        Cast specified columns to integer type.

        Parameters:
        - df (pyspark.sql.DataFrame): The PySpark DataFrame to be processed.

        Returns:
        pyspark.sql.DataFrame: The DataFrame with specified columns cast to integer type.
        """
        for col in conf.cols_to_cast:
            df = df.withColumn(col, F.col(col).cast('int'))
        return df

    def execute(self, df=None):
        """
        Execute a series of data processing steps on the provided DataFrame.

        Parameters:
        - df (pyspark.sql.DataFrame, optional): The PySpark DataFrame to be processed. Default is None.

        Returns:
        pyspark.sql.DataFrame: The processed DataFrame.
        """
        if df is not None:
            df.cache()
            df = self.fillna(df)
            df = self.cast_cols_to_int(df)
            if 'year' in df.columns:
               df = df.drop('year')
            if 'month' in df.columns:
               df = df.drop('month')
            if 'day' in df.columns:
               df = df.drop('day')
        # df = df.select(list(set(self.entity.final_features + self.extra_cols)))
        return df


def rename_duplicate_columns(df):
    new_columns = []
    seen = {}
    for cl in df.columns:
        if cl in seen:
            seen[cl] += 1
            new_columns.append(f"{cl}_{seen[cl]}")
        else:
            seen[cl] = 0
            new_columns.append(cl)
    return df.toDF(*new_columns)
