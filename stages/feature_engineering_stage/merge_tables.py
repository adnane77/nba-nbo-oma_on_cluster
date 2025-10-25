from common.utils import *

class MergeTables:
    """
    Class representing a utility for merging two DataFrames.

    Methods:
        - join_tables(df_base, df_feat, columns_to_drop=["msisdn", "date", "ACTIV_date"]): Static method to join two DataFrames and drop specified columns.

    Example:
        # Merge two DataFrames
        merged_df = MergeTables.join_tables(df_base, df_feat)
    """

    @staticmethod
    def join_tables(df_base, df_feat, columns_to_drop=["msisdn", "date", "ACTIV_date"]):
        """
        Static method to join two DataFrames and drop specified columns.

        Args:
            - df_base (DataFrame): The base DataFrame to be merged.
            - df_feat (DataFrame): The DataFrame containing features to be merged.
            - columns_to_drop (list, optional): A list of column names to drop from the merged DataFrame. Defaults to ["msisdn", "date", "ACTIV_date"].

        Returns:
            - DataFrame: The merged DataFrame after dropping specified columns.
        """
        df = (
            df_base.join(
                df_feat,
                [df_base.msisdn == df_feat.msisdn,
                 df_base.date == df_feat.date],
                "left")
        )
        for col in columns_to_drop:
            df = df.drop(df_feat[col])

        return df
