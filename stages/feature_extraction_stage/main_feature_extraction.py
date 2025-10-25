from common.utils import * 
from common.hardcoded import FeatureExtraction as conf
from abc import ABC, abstractmethod

class FeatureExtraction(ABC):
    """
    Abstract class representing a feature extraction stage in a data processing pipeline.

    Attributes:
        - entity (object, optional): An instance of an entity class associated with the feature extraction stage.
                                   Defaults to None.
    
    Methods:
        - __init__(self, entity=None): Constructor method to initialize the FeatureExtraction instance.
        - sum_nan(self, col1, col2): Method to sum two columns while handling NaN values.
        - calc_sum(self, col, window=None, no_action=False): Method to calculate the sum of a column, optionally over a window.
        - no_action(self, df, col, col_new, threshold=None, only_null=False): Method to determine if an action should be taken based on a column's value.
        - is_action(self, df, col, col_new): Method to determine if an action is present based on a column's value.
        - difference(self, col1, col2): Method to calculate the difference between two columns.
        - change(self, col1, col2): Method to calculate the percentage change between two columns.
        - evol(self, df, windows, main_col, prefix, ef=''): Method to calculate the evolution of a column over different windows.
        - in_vs_out(self, df, main_col, windows): Method to compare the average of a column inside and outside different windows.
        - create_features_count(self, main_col, df, windows, ftype=None, count_col=None, only_sum=False, calc_evol=True, no_action=False): Method to create count-based features for a column.
        - identify_streaks(self, df, col_MSISDN, col_DATE, no_action_col): Method to identify streaks in a column based on no-action values.
        - create_features_sum(self, main_col, df, windows): Method to create sum-based features for a column.
        - create_features_count_consec(self, df, main_col, streak_col, minus_windows): Method to create consecutive count-based features for a column.
        - drop_temp_cols(self, df): Method to drop temporary columns from the DataFrame.
        - execute(self, df): Abstract method to be implemented by subclasses for executing the feature extraction logic.

    Example:
        # Create an instance of a FeatureExtraction subclass
        feature_extractor = MyFeatureExtraction()
        # Execute feature extraction on a DataFrame
        extracted_df = feature_extractor.execute(input_df)
    """

    def __init__(self, entity=None):
        """
            Constructor method to initialize the FeatureExtraction instance.

            Args:
                - entity (object, optional): An instance of an entity class associated with the feature extraction stage.
                                        Defaults to None.

            Attributes:
                - entity (object): An instance of the entity class associated with the feature extraction stage.
                - stage_type (str): The type of stage, which is 'feature_extraction'.
                - msisdn_3M (Column): A column representing the 3-month window for the 'msisdn' entity, defined using the 'Utils.define_msisdn_window_past' method.
                - msisdn_2M (Column): A column representing the 2-month window for the 'msisdn' entity, defined using the 'Utils.define_msisdn_window_past' method.
                - msisdn_1M (Column): A column representing the 1-month window for the 'msisdn' entity, defined using the 'Utils.define_msisdn_window_past' method.
                - msisdn_Mminus3 (Column): A column representing the 3-month window for the 'msisdn' entity with a 60-day offset, defined using the 'Utils.define_msisdn_window_past' method.
                - msisdn_Mminus2 (Column): A column representing the 2-month window for the 'msisdn' entity with a 30-day offset, defined using the 'Utils.define_msisdn_window_past' method.
                - msisdn_Mminus1 (Column): A column representing the 1-month window for the 'msisdn' entity with a 30-day offset, defined using the 'Utils.define_msisdn_window_past' method.
                - windows (dict): A dictionary containing configurations for different time windows, such as '3M', '2M', and '1M', each with period_sort, period, and window information.
                - minus_windows (dict): A dictionary containing configurations for different time windows with a negative offset, such as 'M-3', 'M-2', and 'M-1',
                                    each with period_sort, period, and window information.
        """
        self.entity = entity
        self.stage_type = 'feature_extraction'
        self.msisdn_3M = Utils.define_msisdn_window_past(conf.col_MSISDN, conf.col_DATE, 90, 0)
        self.msisdn_2M = Utils.define_msisdn_window_past(conf.col_MSISDN, conf.col_DATE, 60, 0)
        self.msisdn_1M = Utils.define_msisdn_window_past(conf.col_MSISDN, conf.col_DATE, 30, 0)
        self.msisdn_Mminus3 = Utils.define_msisdn_window_past(conf.col_MSISDN, conf.col_DATE, 90, 60)
        self.msisdn_Mminus2 = Utils.define_msisdn_window_past(conf.col_MSISDN, conf.col_DATE, 60, 30)
        self.msisdn_Mminus1 = Utils.define_msisdn_window_past(conf.col_MSISDN, conf.col_DATE, 30, 0)
        self.windows = {'3M': {'period_sort': 90, 'period': 90, 'window': self.msisdn_3M},
                        '2M': {'period_sort': 60, 'period': 60, 'window': self.msisdn_2M},
                        '1M': {'period_sort': 30, 'period': 30, 'window': self.msisdn_1M}}
        self.minus_windows = {'M-3': {'period_sort': 90, 'period': 30, 'window': self.msisdn_Mminus3},
                            'M-2': {'period_sort': 60, 'period': 30, 'window': self.msisdn_Mminus2},
                            'M-1': {'period_sort': 30, 'period': 30, 'window': self.msisdn_Mminus1}}


    def sum_nan(self, col1, col2):
        """
    Calculate the sum of two columns while handling null values.

    This method returns a PySpark Column expression that computes the sum of two columns, 'col1' and 'col2'.
    If 'col1' is null and 'col2' is not null, it returns the value of 'col2'.
    If 'col2' is null and 'col1' is not null, it returns the value of 'col1'.
    Otherwise, it calculates the sum of 'col1' and 'col2'.

    Args:
        - col1 (Column): The first column to be summed.
        - col2 (Column): The second column to be summed.

    Returns:
        - Column: A PySpark Column expression representing the sum of 'col1' and 'col2' while handling null values.
    """
        return F.when(col1.isNull() & ~col2.isNull(), col2).otherwise(
            F.when(col2.isNull() & ~col1.isNull(), col1).otherwise(col1 + col2))

    def calc_sum(self, col, window=None, no_action=False):
        """
    Calculate the sum of one or multiple columns with optional window-based aggregation.

    This method returns a PySpark Column expression that computes the sum of one or multiple columns specified
    in the 'col' argument. If 'no_action' is False (default), the sum is calculated using the `F.coalesce` function
    to handle null values and the result is a single value representing the sum of all non-null values in the columns.
    If 'no_action' is True, the sum is calculated without handling null values, and the result is a PySpark Column
    expression for each individual column.

    If 'window' is provided, the sum can be aggregated using a window function over a specified window.

    Args:
        - col (str or list): The name of the column or a list of column names to calculate the sum.
        - window (WindowSpec, optional): A PySpark WindowSpec object representing the window for aggregation.
                                       Defaults to None, which means no window-based aggregation.
        - no_action (bool, optional): If True, calculate the sum without handling null values.
                                    If False (default), handle null values using the `F.coalesce` function.

    Returns:
        - Column or list of Columns: The sum of the specified column(s) or a list of PySpark Column expressions,
        one for each individual column, if 'no_action' is True.
    """
        if not isinstance(col, list):
            col = [col]
        if no_action:
            func = sum(F.col(col_name) for col_name in col if col_name)
        else:
            func = F.coalesce(sum(F.col(col_name) for col_name in col if col_name), F.lit(0))
        if window is not None:
            func = F.sum(func).over(window)
        return func

    def no_action(self, df, col, col_new, threshold=None, only_null=False):
        """
    Calculate a no-action indicator for a column in the DataFrame.

    The no-action indicator is a binary column that identifies whether a certain condition is met or not in a given column.
    The condition is specified by the 'threshold' parameter, and the threshold value determines whether a value in the column
    is considered as 'no-action' (0) or 'action' (1).

    If the 'threshold' parameter is not provided, the method will use the default threshold of 0, meaning that any non-zero
    value in the column will be considered as an 'action' (1) and a zero or null value will be considered as 'no-action' (0).

    If 'only_null' is True, the method will only consider null values in the column as 'no-action' (0), regardless of the
    'threshold' value. If 'only_null' is False (default), the method will use the specified 'threshold' to determine
    whether a value is an 'action' (1) or 'no-action' (0).

    Args:
        - df (DataFrame): The input PySpark DataFrame.
        - col (str): The name of the column for which to calculate the no-action indicator.
        - col_new (str): The name of the new column to be added to the DataFrame to store the no-action indicator.
        - threshold (float, optional): The threshold value to determine whether a value is an 'action' (1) or 'no-action' (0).
                                     If not provided, the default threshold of 0 will be used.
        - only_null (bool, optional): If True, consider only null values in the column as 'no-action' (0).
                                    If False (default), use the specified 'threshold' to determine 'action' or 'no-action'.

    Returns:
        - DataFrame: The input DataFrame with the new 'col_new' column added, containing the no-action indicator.
    """
        if threshold:
            condition = (F.col(col) < threshold)
        else:
            condition = (F.col(col) == 0)
        if only_null:
            df = df.withColumn(col_new, F.when(F.col(col).isNull(), F.lit(1)).otherwise(F.lit(0)))
        else:
            df = df.withColumn(col_new, F.when(condition | (F.col(col).isNull()), F.lit(1)).otherwise(F.lit(0)))
        return df

    def is_action(self, df, col, col_new):
        """
    Calculate an action indicator for a column in the DataFrame.

    The action indicator is a binary column that identifies whether a value is an 'action' (1) or 'no-action' (0) in the given column.
    A non-null value in the column will be considered an 'action' (1), and a null value will be considered 'no-action' (0).

    Args:
        - df (DataFrame): The input PySpark DataFrame.
        - col (str): The name of the column for which to calculate the action indicator.
        - col_new (str): The name of the new column to be added to the DataFrame to store the action indicator.

    Returns:
        - DataFrame: The input DataFrame with the new 'col_new' column added, containing the action indicator.
    """
        df = df.withColumn(col_new, F.when(~F.col(col).isNull(), F.lit(1)).otherwise(F.lit(0)))
        return df

    def difference(self, col1, col2):
        """
    Calculate the difference between two columns in the DataFrame.

    Args:
        - col1 (str): The name of the first column.
        - col2 (str): The name of the second column.

    Returns:
        - Column: A PySpark Column representing the difference between the values in 'col1' and 'col2'.
    """
        return F.col(col1) - F.col(col2)

    def change(self, col1, col2):
        return F.when(F.col(col1)+F.col(col2) == 0, 0).otherwise((F.col(col2) - F.col(col1)) / (F.col(col2) + F.col(col1)))

    def evol(self, df, windows, main_col, prefix, ef=''):
        """
    Calculate the evolution of a main column over different windows in the DataFrame.

    Args:
        - df (DataFrame): The input DataFrame.
        - windows (dict): A dictionary containing the window definitions, with window names as keys.
        - main_col (str): The name of the main column for which evolution is calculated.
        - prefix (str): The prefix to be added to new column names (optional).
        - ef (str): The evolution feature name (optional).

    Returns:
        - DataFrame: The DataFrame with additional columns representing the evolution of the main column.
    """
        output_features = {}
        sorted_wnames = sorted(windows, key=lambda x: windows.get(x)['period_sort'])
        for i in range(len(sorted_wnames)-1):
            col1 = f"{prefix + '_' if prefix else ''}{main_col}_{sorted_wnames[i]}"
            col2 = f"{prefix + '_' if prefix else ''}{main_col}_{sorted_wnames[i + 1]}"
            col_evol = f"EVOL_{prefix}_{main_col}_{sorted_wnames[i]}_{ef}_{sorted_wnames[i + 1]}".replace('__', '_')
            output_features[col_evol] = self.change(col2, col1)
        df = df.select('*', *[op.alias(feature) for feature, op in output_features.items()])
        return df

    def in_vs_out(self, df, main_col, windows):
        """
    Calculate the difference between the average values of a main column inside and outside specific windows.

    Args:
        - df (DataFrame): The input DataFrame.
        - main_col (str): The name of the main column for which the comparison is performed.
        - windows (dict): A dictionary containing the window definitions, with window names as keys.

    Returns:
        - DataFrame: The DataFrame with additional columns representing the comparison between average values inside and outside the windows.
    """
        output_features = {}
        for wname, window in windows.items():
            col1 = f"AVG_{main_col}_OUT_{wname}"
            col2 = f"AVG_{main_col}_IN_{wname}"
            col_new = f"AVG_{main_col}_OUT_vs_IN_{wname}"
            output_features[col_new] = self.change(col1=col1, col2=col2)
        main_col_ = f"{main_col}_OUT_vs_IN"
        df = df.select('*', *[op.alias(feature) for feature, op in output_features.items()])
        df = self.evol(df=df, main_col=main_col_, windows=windows, prefix='AVG', ef='vs')
        return df

    def create_features_count(self, main_col, df, windows, ftype=None, count_col=None, only_sum=False, calc_evol=True, no_action=False):
        """
    Create features based on the count of occurrences of a main column within specified windows.

    Args:
        - main_col (str): The name of the main column for which the count features will be created.
        - df (DataFrame): The input DataFrame.
        - windows (dict): A dictionary containing the window definitions, with window names as keys.
        - ftype (str, optional): The feature type (e.g., 'IN' or 'OUT') to be considered in case of special processing (default: None).
        - count_col (str, optional): The name of the column representing the count (default: None).
        - only_sum (bool, optional): If True, only the sum of counts within each window will be calculated (default: False).
        - calc_evol (bool, optional): If True, the evolution of counts between windows will be calculated (default: True).
        - no_action (bool, optional): If True, the count will be treated as 0 if no action was performed (default: False).

    Returns:
        - DataFrame: The DataFrame with additional columns representing the count features.
    """
        output_features = {}
        if ftype:
            output_features[main_col] = self.sum_nan(F.col(f"{main_col}_IN"), F.col(f"{main_col}_OUT"))
        for wname, wdef in windows.items():
            if ftype:
                output_features[main_col + '_' + wname] = self.sum_nan(F.col(f"{main_col}_IN_{wname}"), F.col(f"{main_col}_OUT_{wname}"))
            else:
                output_features[main_col+'_'+wname] = self.calc_sum(main_col, wdef['window'], no_action)
        df = df.select('*', *[op.alias(feature) for feature, op in output_features.items()])
        output_features = {}
        for wname, wdef in windows.items():
            if not only_sum:
                if count_col:
                    output_features[f'AVG_{main_col}_{wname}'] = F.col(main_col + '_' + wname) / F.col(count_col + '_' + wname)
                else:
                    output_features[f'AVG_{main_col}_{wname}'] = F.col(main_col+'_'+wname) / wdef['period']
        df = df.select('*', *[op.alias(feature) for feature, op in output_features.items()])
        if not only_sum:
            if calc_evol:
                df = self.evol(df=df, main_col=main_col, windows=windows, prefix='', ef='vs')
        return df
    
    def identify_streaks(self, df,col_MSISDN, col_DATE,  no_action_col):
        df = (
            df.withColumn(
                conf.temp_start_streak,
                F.when(F.col(no_action_col) != F.lead(no_action_col, -1).over(
                    Window.partitionBy(col_MSISDN).orderBy(col_DATE)), 1).otherwise(0))
            .withColumn(
                conf.temp_streak_id,
                F.sum(conf.temp_start_streak).over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)))
            .withColumn(
                conf.temp_streak_counter,
                F.row_number().over(Window.partitionBy([col_MSISDN, conf.temp_streak_id]).orderBy(col_DATE)))
            .withColumn(
                conf.temp_streak_counter_0,
                F.col(conf.temp_streak_counter) * F.col(no_action_col))
        )
        return df

        
    def create_features_sum(self, main_col, df, windows):
        output_features = {}
        for wname, wdef in windows.items():
            output_features[main_col+'_'+wname] = self.calc_sum(main_col, wdef['window'])
        df = df.select('*', *[op.alias(feature) for feature, op in output_features.items()])
        return df

    def create_features_count_consec(self, df, main_col, streak_col, minus_windows):
        """
    Create features based on the count of occurrences of a main column within specified windows.

    Args:
        - main_col (str): The name of the main column for which the count features will be created.
        - df (DataFrame): The input DataFrame.
        - windows (dict): A dictionary containing the window definitions, with window names as keys.
        - ftype (str, optional): The feature type (e.g., 'IN' or 'OUT') to be considered in case of special processing (default: None).
        - count_col (str, optional): The name of the column representing the count (default: None).
        - only_sum (bool, optional): If True, only the sum of counts within each window will be calculated (default: False).
        - calc_evol (bool, optional): If True, the evolution of counts between windows will be calculated (default: True).
        - no_action (bool, optional): If True, the count will be treated as 0 if no action was performed (default: False).

    Returns:
        - DataFrame: The DataFrame with additional columns representing the count features.
    """
        output_features = {}
        for wname, window in minus_windows.items():
            output_features[f"MAX_CONSEC_{main_col}_{wname}"] = F.max(streak_col).over(window['window'])
        df = df.select('*', *[op.alias(feature) for feature, op in output_features.items()])
        df = self.evol(df=df, main_col=main_col, windows=minus_windows, prefix='MAX_CONSEC', ef='vs')
        return df

    def drop_temp_cols(self, df):
        """
    Drop temporary columns from the DataFrame.

    Args:
        - df (DataFrame): The input DataFrame.

    Returns:
        - DataFrame: The DataFrame with temporary columns removed.
    """

        cols_to_drop = [x for x in df.columns if x.startswith("temp_")]

        if self.entity.drop_columns:
            cols_to_drop += self.entity.drop_columns

        # check if value is in df.columns
        for col in cols_to_drop:
            if col not in df.columns:
                cols_to_drop.remove(col)

        df = df.drop(*cols_to_drop)

        return df

    @abstractmethod
    def execute(self, df):
        """
    Abstract method to be implemented in subclasses for executing the feature extraction process.

    Args:
        - df (DataFrame): The input DataFrame.

    Returns:
        - DataFrame: The DataFrame with extracted features.
    """
        pass