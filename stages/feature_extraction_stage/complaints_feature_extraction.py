from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.complaints import Complaints
from common.utils import Utils
from pyspark.sql.types import IntegerType, StringType
from pyspark.sql.functions import udf
from common.hardcoded import FeatureExtraction as conf
import pyspark.sql.functions as F

class ComplaintsFeatureExtraction(FeatureExtraction):
    """
    Class representing a feature extraction stage for a specific entity 'Complaints' in a data processing pipeline.

    Attributes:
        - entity (Complaints, optional): An instance of the 'Complaints' entity class to be used for feature extraction.
                                       Defaults to an instance of the Complaints class.

    Methods:
        - __init__(self, entity=Complaints()): Constructor method to initialize the ComplaintsFeatureExtraction instance.
        - classify_reason(reason): Static method to classify reasons based on keywords.
        - classify_subject(subject): Static method to classify subjects based on keywords.
        - case_duration(open_date, close_date): Static method to calculate the case duration.
        - is_resolved(self, df): Method to mark complaints as resolved or not.
        - encode_col(self, df, encode_cols): Method to one-hot encode categorical columns.
        - get_dummies(self, df): Method to create dummy features for categorical columns.
        - execute(self, df): Method to execute the feature extraction logic on a DataFrame.

    Example:
        # Create an instance of ComplaintsFeatureExtraction
        complaints_extractor = ComplaintsFeatureExtraction()
        # Execute feature extraction on a DataFrame
        extracted_df = complaints_extractor.execute(input_df)
    """

    def __init__(self, entity=Complaints()):
        """
        Constructor method to initialize the ComplaintsFeatureExtraction instance.

        Args:
            - entity (Complaints, optional): An instance of the 'Complaints' entity class to be used for feature extraction.
                                           Defaults to an instance of the Complaints class.
        """
        super().__init__(entity=entity)
        self.categorical_cols = [self.entity.reason, self.entity.subject]
        self.msisdn_Mminus3 = Utils.define_msisdn_window_past(self.entity.msisdn, self.entity.date, 90, 60)
        self.msisdn_Mminus2 = Utils.define_msisdn_window_past(self.entity.msisdn, self.entity.date, 60, 30)
        self.msisdn_Mminus1 = Utils.define_msisdn_window_past(self.entity.msisdn, self.entity.date, 30, 0)
        self.minus_windows = {'M-3': {'period_sort': 90, 'period': 30, 'window': self.msisdn_Mminus3},
                              'M-2': {'period_sort': 60, 'period': 30, 'window': self.msisdn_Mminus2},
                              'M-1': {'period_sort': 30, 'period': 30, 'window': self.msisdn_Mminus1}}

    @staticmethod
    @udf(StringType())
    def classify_reason(reason):
        """
        Static method to classify reasons based on keywords.

        Args:
            - reason (str): The reason string to be classified.

        Returns:
            - str: The category/class of the reason.
        """
        if not reason:
            return ""
        max_matches = 0
        category = "Miscellaneous"
        # Iterate over categories and count number of matching keywords
        for cat, keywords in Complaints.categories.items():
            matches = sum(1 for keyword in keywords if keyword.lower() in reason.lower())
            if matches > max_matches:
                max_matches = matches
                category = cat
        return category

    @staticmethod
    @udf(StringType())
    def classify_subject(subject):
        """
        Static method to classify subjects based on keywords.

        Args:
            - subject (str): The subject string to be classified.

        Returns:
            - str: The category/class of the subject.
        """
        if not subject:
            return ""
        max_matches = 0
        category = "Miscellaneous"
        # Iterate over categories and count number of matching keywords
        for cat, keywords in Complaints.subjects.items():
            matches = sum(1 for keyword in keywords if keyword.lower() in subject.lower())
            if matches > max_matches:
                max_matches = matches
                category = cat
        return category

    @staticmethod
    @udf(IntegerType())
    def case_duration(open_date, close_date):
        """
        Static method to calculate the case duration.

        Args:
            - open_date (datetime.date): The open date of the complaint.
            - close_date (datetime.date): The close date of the complaint.

        Returns:
            - int: The duration of the complaint in days.
        """
        if open_date and close_date:
            return (close_date - open_date).days + 1
        return 0

    def is_resolved(self, df):
        """
        Method to mark complaints as resolved or not.

        Args:
            - df (DataFrame): The input DataFrame containing the complaints data.

        Returns:
            - DataFrame: The DataFrame with the 'resolved' column added indicating if a complaint is resolved or not.
        """
        df = df.withColumn(self.entity.resolved, F.when(~F.col(self.entity.close_date).isNull(), 1).otherwise(0))
        return df

    # def encode_col(self, df, encode_cols):
    #     """
    #     Method to one-hot encode categorical columns.

    #     Args:
    #         - df (DataFrame): The input DataFrame to be encoded.
    #         - encode_cols (list): A list of column names to be one-hot encoded.

    #     Returns:
    #         - DataFrame: The DataFrame with one-hot encoded columns.
    #     """
    #     unique_vals = [df.select(encode_col).distinct().rdd.map(lambda r: r[0]).collect() for encode_col in encode_cols]
    #     encoded = sum([[F.when(df[encode_col] == F.lit(col_name), 1).otherwise(0).alias(f'{encode_col}_{"_".join(col_name.split())}') for col_name in unique_val if col_name] for unique_val, encode_col in zip(unique_vals, encode_cols)], [])
    #     df = df.select("*", *encoded)
    #     unique_vals = [[f'{encode_col}_{"_".join(val.split())}' for val in unique_val if val] for unique_val, encode_col in zip(unique_vals, encode_cols)]
    #     return df, sum(unique_vals, []), unique_vals[0]

    # def get_dummies(self, df):
    #     """
    #     Method to create dummy features for categorical columns.

    #     Args:
    #         - df (DataFrame): The input DataFrame to be processed.

    #     Returns:
    #         - DataFrame: The DataFrame with dummy features created for categorical columns.
    #     """
    #     df, dummy_cols, unique_values = self.encode_col(df, self.categorical_cols)
    #     df = df.drop(*self.categorical_cols)
    #     group_cols = list(set(df.columns) - set([self.entity.msisdn, self.entity.date]))
    #     df = Utils.agg_cols(df=df, cols=group_cols, grp_cols=[self.entity.msisdn, self.entity.date])
    #     for dummy_col in dummy_cols:
    #         if dummy_col:
    #             df = self.create_features_count(main_col=dummy_col, df=df, windows=self.minus_windows, only_sum=True)
    #     df = df.select('*', self.calc_sum(col=unique_values).alias(self.entity.count_complaints))
    #     df = df.drop(*dummy_cols)
    #     return df

    def execute(self, df):
        """
        Method to execute the feature extraction logic on a DataFrame.

        Args:
            - df (DataFrame): The input DataFrame to be processed.

        Returns:
            - DataFrame: The output DataFrame after executing the feature extraction logic.
        """
        df = self.is_resolved(df)
        df = df.withColumn(self.entity.count_complaints, F.when(~F.col(self.entity.open_date).isNull(), 1).otherwise(0))
        df = df.withColumn(self.entity.duration, ComplaintsFeatureExtraction.case_duration(F.col(self.entity.open_date), F.col(self.entity.close_date))).drop(self.entity.open_date, self.entity.close_date)
        df = Utils.agg_cols(df=df, grp_cols=[self.entity.msisdn, self.entity.date], cols=[self.entity.duration, self.entity.count_complaints, self.entity.resolved])
        df = self.create_features_count(main_col=self.entity.count_complaints, df=df, windows=self.minus_windows)
        df = self.create_features_count(main_col=self.entity.resolved, df=df, windows=self.minus_windows, count_col=self.entity.count_complaints, calc_evol=False).drop(self.entity.resolved)
        df = self.create_features_count(main_col=self.entity.duration, df=df, windows=self.minus_windows, calc_evol=False).drop(self.entity.duration)
        # df = df.drop(*conf.cols_to_drop_by_table["complaints"])
        df = self.drop_temp_cols(df)
        fill_columns = [col for col in df.columns if col not in ['msisdn', 'date']]
        for column in fill_columns:
            df = df.withColumn(column, F.coalesce(F.col(column), F.lit(0)))
        return df
