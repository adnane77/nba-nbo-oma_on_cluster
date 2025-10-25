from common.hardcoded import MSISDN_base, AdmConf, SC_conf as sc_conf, Environment
from pyspark.sql import functions as F
from functools import reduce
from pyspark.sql.window import Window
import operator
from pyspark.sql import SparkSession
from pyspark.sql.types import *
# from operator import add
import re
from pyspark.sql.functions import udf


class Utils:
    """
        A utility class that provides common functions and attributes.

        Attributes:
            - spark (SparkSession or None): A reference to a SparkSession object.
                

            - operations (dict): A dictionary that maps string operators ('>' and '<') to their corresponding operator functions from the operator module.
    """
    spark = None
    operations = {'>': operator.gt,
                  '<': operator.lt}

    def create_spark_session(process_name):
        """
            Create spark session to be able to use spark object and functions

        Parameters:
           - process_name (str): name of session to create

        Returns:
           - object: spark object
        """
        Utils.spark = SparkSession.builder.appName(process_name).getOrCreate()
        Utils.spark.conf.set("spark.sql.session.timeZone", "GMT+3")
        Utils.spark.conf.set("spark.sql.parquet.enableVectorizedReader", "false")
        Utils.spark.conf.set("spark.sql.codegen.wholeStage", "false")
        Utils.spark.sql("set spark.sql.legacy.timeParserPolicy=LEGACY")
        Utils.spark._jsc.hadoopConfiguration().set("fs.gs.project.id", Environment.project_id_gcp)
        Utils.spark._jsc.hadoopConfiguration().set(
            "fs.gs.auth.service.account.email",
            Environment.service_account_dataproc,
        )
        Utils.spark._jsc.hadoopConfiguration().set("fs.gs.auth.service.account.enable", "true")

        Utils.spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

    @staticmethod
    def generate_series_dates_between(start, stop, interval, name_col_date):

        """
            Generate a DataFrame with a series of dates between the given start and stop dates.

            Parameters:
               - start (str): The starting date in string format (e.g., "YYYY-MM-DD").
               - stop (str): The ending date in string format (e.g., "YYYY-MM-DD").
               - interval (str): The interval between dates as a string in the format "N [time unit]",
                                where N is an integer and [time unit] can be "day(s)", "week(s)",
                                "month(s)", or "year(s)".
               - name_col_date (str): The name of the column that will store the dates in the output DataFrame.

            Returns:
               - pyspark.DataFrame: A DataFrame containing a series of dates between the start and stop dates,
                                with the specified interval.
        """
        # Determine start and stops in epoch seconds
        start, stop = Utils.spark.createDataFrame([(start, stop)], ("start", "stop")) \
            .select([F.col(c).cast("timestamp").cast("long") for c in ("start", "stop")]).first()
        # Create range with increments and cast to timestamp
        output = Utils.spark.range(start, stop, interval).select(F.col("id").cast("timestamp").alias("value")) \
            .withColumn(name_col_date, F.col("value").cast('date')).drop(F.col("value"))
        return output

    def encode_col(df, encode_cols):

        if not isinstance(encode_cols, list):
            encode_cols = [encode_cols]

        unique_vals = [df.select(encode_col).distinct().rdd.map(lambda r: r[0]).collect() for encode_col in encode_cols]
        encoded = sum([[F.when(df[encode_col] == F.lit(col_name), 1).otherwise(0).alias(f'{"_".join(col_name.split())}')
                        for col_name in
                        unique_val if col_name] for unique_val, encode_col in zip(unique_vals, encode_cols)], [])
        df = df.select("*", *encoded)
        unique_vals = [[f'{"_".join(val.split())}' for val in unique_val if val] for unique_val, encode_col in
                       zip(unique_vals, encode_cols)]
        # return df, sum(unique_vals, []), unique_vals[0]
        return df, unique_vals[0]

    @staticmethod
    def encode_cols(df, encode_cols):
        """
    Encode categorical columns in a DataFrame using one-hot encoding.

    Parameters:
       - df (pyspark.sql.DataFrame): The DataFrame containing the categorical columns to be one-hot encoded.
       - encode_cols (list or str): The name(s) of the column(s) to be one-hot encoded. It can be a single column name as
                                   a string or a list of column names.

    Returns:
        tuple:
            - pyspark.sql.DataFrame: The DataFrame with the specified columns one-hot encoded and appended to the original
                                     DataFrame.
            - list: A list of strings containing the new column names generated after one-hot encoding. Each string follows
                    the format: "<column_name>_<category_name>", where "<column_name>" is the original column name and
                    "<category_name>" is the distinct value in the column.
        """
        if not isinstance(encode_cols, list):
            encode_cols = [encode_cols]

        unique_vals = [df.select(encode_col).distinct().rdd.map(lambda r: r[0]).collect() for encode_col in encode_cols]
        encoded = sum([[F.when(df[encode_col] == F.lit(col_name), 1).otherwise(0).alias(
            f'{encode_col}_{"_".join(col_name.split())}') for col_name in
                        unique_val if col_name] for unique_val, encode_col in zip(unique_vals, encode_cols)], [])
        df = df.select("*", *encoded)
        unique_vals = [[f'{encode_col}_{"_".join(val.split())}' for val in unique_val if val] for unique_val, encode_col
                       in zip(unique_vals, encode_cols)]
        # return df, sum(unique_vals, []), unique_vals[0]
        return df, unique_vals[0]

    # @staticmethod
    # def encode_col(df, encode_col):
    #     unique_vals = df.select(encode_col).distinct().rdd.map(lambda r: r[0]).collect()
    #     for col_name in unique_vals:
    #         if not col_name:
    #             continue
    #         df = df.withColumn(col_name, F.when(F.col(encode_col) == col_name, 1).otherwise(0))
    #     return df, unique_vals

    @staticmethod
    def agg_cols(df, cols, grp_cols):

        """
            Perform aggregation on specified columns in a DataFrame based on grouping columns.

            Parameters:
               - df (pyspark.DataFrame): The DataFrame on which aggregation is to be performed.
               - cols (list): A list of column names to be aggregated. It can contain numerical columns only.
               - grp_cols (list): A list of column names to be used as grouping columns for aggregation.

            Returns:
               - pyspark.DataFrame: The DataFrame with aggregated results based on the specified grouping and columns.
        """
        func = [F.sum]
        agg_cv = cols
        expr_cv = [f(F.col(c)) for f in func for c in agg_cv if c]
        df = df.groupBy(*grp_cols).agg(*expr_cv)
        df = df.toDF(*(c.replace('sum(', '') for c in df.columns))
        df = df.toDF(*(c.replace(')', '') for c in df.columns))
        return df

    @staticmethod
    def filter(df, threshold, prop, condition):
        """
            Filter a DataFrame based on a condition and a threshold proportion.

            Parameters:
               - df (pyspark.DataFrame): The DataFrame to be filtered.
               - threshold (float): The threshold proportion. If the proportion of rows satisfying the condition is below this
                                threshold, the rows will be filtered out.
               - prop (float): The proportion of rows satisfying the condition in the DataFrame.
               - condition (pyspark.Column): The condition used to filter the DataFrame.

            Returns:
               - pyspark.DataFrame: The filtered DataFrame.

            Raises:
               - ValueError: If the proportion of rows satisfying the condition is above or equal to the threshold.
        """
        print("  prop:", round(prop, 10))
        if prop < threshold:
            MSISDN_to_drop = df.filter(condition).select('msisdn').withColumn('idx', F.lit(1))
            df = df.join(MSISDN_to_drop, on='msisdn', how='left').filter(F.col('idx').isNull()).drop('idx')
        else:
            raise ValueError("      Too many exceptions, check source.")
        return df

    @staticmethod
    def w_unbounded_preceding(col_MSISDN, col_DATE, upper_bound=0, lower_bound=Window.unboundedPreceding):

        """
            Create a window specification with unbounded preceding and optional upper bound.

            Parameters:
               - col_MSISDN (str): The name of the column used for partitioning the window. It specifies the groups or
                                partitions within which the window function will be applied.
               - col_DATE (str): The name of the column used for ordering the window. It determines the order in which the rows
                                will be included in the window frame.
               - upper_bound (int or str, optional): The upper bound of the window frame. If set to 0 (default), there is no upper
                                                bound (unbounded preceding). If set to a non-zero integer, it specifies the
                                                number of rows after the current row to include in the window frame.
                                                If set to a string, it should be a timedelta expression representing the
                                                time range after the current row. (e.g., "1 week", "3 days", etc.).
               - lower_bound (int or str, optional): The lower bound of the window frame. It is usually set to
                                                Window.unboundedPreceding (default) to include all rows from the beginning of
                                                the partition to the current row.

            Returns:
               - pyspark.sql.Window: A PySpark Window specification with the defined partitioning, ordering, and range boundaries.
        """
        w = (
            Window()
            .partitionBy(F.col(col_MSISDN))
            .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
            .rangeBetween(lower_bound, upper_bound)
        )
        return w

    @staticmethod
    def drop_temp_cols(df, initial_cols_to_drop=None):
        """
            Drop temporary columns from a DataFrame.

            Parameters:
               - df (pyspark.DataFrame): The DataFrame from which the columns will be dropped.
               - initial_cols_to_drop (list, optional): A list of column names to be dropped in addition to the temporary columns.
                                                    Default is None.

            Returns:
               - pyspark.DataFrame: The DataFrame with the specified columns dropped.
        """

        new_cols_to_drop = [x for x in df.columns if x.startswith("temp_")]
        cols_to_drop = initial_cols_to_drop + new_cols_to_drop

        # check if value is in df.columns
        for col in cols_to_drop:
            if col not in df.columns:
                cols_to_drop.remove(col)

        df = df.drop(*cols_to_drop)

        return df

    @staticmethod
    def w_unbounded_following(col_MSISDN, col_DATE, lower_bound=0, upper_bound=Window.unboundedFollowing):

        """
            Create a window specification with unbounded following and optional lower bound.

            Parameters:
               - col_MSISDN (str): The name of the column used for partitioning the window. It specifies the groups or partitions
                                within which the window function will be applied.
               - col_DATE (str): The name of the column used for ordering the window. It determines the order in which the rows
                                will be included in the window frame.
               - lower_bound (int, optional): The lower bound of the window frame. If set to 0 (default), there is no lower bound
                                            (unbounded following). If set to a non-zero integer, it specifies the number of rows
                                            before the current row to include in the window frame.
               - upper_bound (int or str, optional): The upper bound of the window frame. It is usually set to
                                                Window.unboundedFollowing (default) to include all rows from the current row
                                                to the end of the partition.

            Returns:
               - pyspark.sql.Window: A PySpark Window specification with the defined partitioning, ordering, and range boundaries.
        """
        w = (
            Window()
            .partitionBy(F.col(col_MSISDN))
            .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
            .rangeBetween(lower_bound, upper_bound)
        )
        return w

    @staticmethod
    def define_msisdn_window_past(col_MSISDN, col_DATE, num_days_start, num_days_end):
        """
            Define a window specification to include past rows within a specified date range.

            Parameters:
               - col_MSISDN (str or list): The name(s) of the column(s) used for partitioning the window. It specifies the groups
                                        or partitions within which the window function will be applied.
               - col_DATE (str): The name of the column used for ordering the window. It determines the order in which the rows
                                will be included in the window frame.
               - num_days_start (int): The number of days for the lower bound of the window frame. It specifies the time range
                                    before the current row to include in the window frame.
               - num_days_end (int): The number of days for the upper bound of the window frame. It specifies the time range
                                    before the current row to include in the window frame.

            Returns:
               - pyspark.sql.Window: A PySpark Window specification with the defined partitioning, ordering, and range boundaries.
        """
        if not isinstance(col_MSISDN, list):
            col_MSISDN = [col_MSISDN]
        days = lambda i: i * 86400
        msisdn_window = (
            Window()
            .partitionBy(*[F.col(col) for col in col_MSISDN])
            .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
            .rangeBetween(-days(num_days_start), -days(num_days_end))
        )
        return msisdn_window

    @staticmethod
    def df_activation_date(df):
        """
            Get the latest activation date for each MSISDN in the DataFrame.

            Parameters:
               - df (pyspark.DataFrame): The DataFrame to be processed.

            Returns:
               - pyspark.DataFrame: The DataFrame containing the latest activation date for each "msisdn".
        """
        df_grouped = df.groupBy("msisdn", "ACTIV_date").count().select("msisdn", "ACTIV_date")
        window = Window.partitionBy(F.col("msisdn")).orderBy(F.col("ACTIV_date").desc())
        df_ACTIV_date = (
            df_grouped.withColumn("row", F.row_number().over(window))
            .filter(F.col("row") == 1).drop("row")
        )
        return df_ACTIV_date

    @staticmethod
    def fill_column(df, column, value):
        """
            Fill a column in the DataFrame with a specified value.

            Parameters:
               - df (pyspark.DataFrame): The DataFrame to be processed.
               - column (str): The name of the column to be filled with the specified value.
               - value (any): The value to fill the column with.

            Returns:
               - pyspark.DataFrame: The DataFrame with the specified column filled with the provided value.

        """
        df = df.withColumn(column, F.lit(value))
        return df

    @staticmethod
    def filter_distinct(df, main_column, key_columns, values, operators):

        """
            Filter a DataFrame based on distinct values of specified columns using comparison operators.

            Args:
               - df (DataFrame): The input DataFrame.
               - main_column (str): The name of the main column to select in the resulting DataFrame.
               - key_columns (list): A list of column names used for filtering.
               - values (list): A list of values corresponding to the key_columns for filtering.
               - operators (list): A list of comparison operators ('==', '>=', '<=', '>', '<', '!=').

            Returns:
               - list: A list of distinct values from the main_column that satisfy the filtering conditions.

            Notes:
                - The input DataFrame should contain all the specified key_columns.
                - The filtering is performed using the specified operators to compare the values of key_columns with the corresponding values in the values list.
                - The resulting list will contain distinct values from the main_column that satisfy the filtering conditions.
        """

        def ev(col, op, v):
            if op == '==':
                return F.col(col) == v
            elif op == '>=':
                return F.col(col) >= v
            elif op == '<=':
                return F.col(col) <= v
            elif op == '>':
                return F.col(col) > v
            elif op == '<':
                return F.col(col) < v
            else:
                return F.col(col) != v

        result = (
            df.filter(reduce(lambda a, b: a & b, map(lambda c, v, op: ev(c, op, v), key_columns, values, operators)))
            .select(F.col(main_column))
        ).withColumn('fltr', F.lit(1))
        return result

    @staticmethod
    def fill_forward(df, id_column, key_column, fill_column, new_col_name):

        """
            Fill null values in a column with the last non-null value within a window partitioned by an ID column
            and ordered by a key column in ascending order.

            Args:
               - df (DataFrame): The input DataFrame.
               - id_column (str): The name of the ID column used for partitioning the window.
               - key_column (str): The name of the key column used for ordering the window.
               - fill_column (str): The name of the column to be filled.
               - new_col_name (str): The name of the new column to store the filled values.

            Returns:
               - DataFrame: A new DataFrame with null values in the fill_column filled with the last non-null value within the window.

            Notes:
                - The input DataFrame should contain the specified id_column, key_column, and fill_column.
                - The returned DataFrame will be a modified version of the input DataFrame with a new column storing the filled values.
                - The filling is performed within a window partitioned by the id_column and ordered by the key_column in ascending order.
                - The null values in the fill_column are replaced with the last non-null value within the window.
        """
        # Fill null's with last *non null* value in the window
        ff = df.withColumn(
            new_col_name,
            F.last(fill_column, True)  # True: fill with last non-null
            .over(
                Window.partitionBy(id_column)
                .orderBy(key_column)
                .rowsBetween(Window.unboundedPreceding, 0)))
        return ff

    @staticmethod
    def fill_backward(df, id_column, key_column, fill_column, new_col_name):

        """
            Fills the null values in the specified column using the first non-null value in a backward window.

            Args:
               - df (DataFrame): The input DataFrame.
               - id_column (str): The column used for partitioning the data.
               - key_column (str): The column used for ordering the data within each partition.
               - fill_column (str): The column containing the values to be filled.
               - new_col_name (str): The name of the new column to store the filled values.

            Returns:
               - DataFrame: The input DataFrame with the specified column filled using a backward window.
        """

        # Fill null's with first *non null* value in the window
        fb = df.withColumn(
            new_col_name,
            F.first(fill_column, True)  # True: fill with first non-null
            .over(
                Window.partitionBy(id_column)
                .orderBy(key_column)
                .rowsBetween(0, Window.unboundedFollowing)))
        return fb

    @staticmethod
    def date_format(df, new_dt_col, dt_col, format):
        """
            Converts a column containing dates in a given format to a new date column with a specified format.

            Args:
               - df (DataFrame): The input DataFrame.
               - new_dt_col (str): The name of the new date column.
               - dt_col (str): The name of the column containing dates to be formatted.
               - format (str): The format of the dates in the source column.

            Returns:
               - DataFrame: The input DataFrame with a new date column in the specified format.

        """
        return df.withColumn(new_dt_col, F.to_date(F.col(dt_col), format))

    @staticmethod
    def update_types_msisdn_base(df, types_dict):
        """
            Updates the data types of columns in the DataFrame based on the provided dictionary.

            Args:
               - df (DataFrame): The input DataFrame.
               - types_dict (dict): A dictionary mapping column names to their desired data types.

            Returns:
               - DataFrame: The input DataFrame with updated column data types.
        """
        for col, ctype in types_dict.items():
            df = df.withColumn(col, F.col(col).cast(ctype))
        return df

    @staticmethod
    def check_and_drop_nas(df, threshold_nas):

        """
            Checks for and drops rows with NaN values in the DataFrame columns.

            Args:
               - df (DataFrame): The input DataFrame.
               - threshold_nas (float): The threshold proportion of NaN values per column. 
                                    Columns with a proportion of NaNs above this threshold will be dropped.

            Returns:
               - DataFrame: The input DataFrame with rows containing NaN values dropped.

            Raises:
               - ValueError: If a column has a proportion of NaNs above the specified threshold.
        """
        count_nas_all = 0
        for coll in df.columns:
            count_nas_all += df.select(F.sum(df[coll].isNull().cast("int"))).first()[0]
        if count_nas_all == 0:
            print("   No NaNs in the table.")
        else:
            for col in df.columns:
                print("   Dealing with NaNs in col", col, "...")
                count_nas = df.select(F.sum(df[col].isNull().cast("int"))).first()[0]
                if count_nas == 0:
                    print("      No NaNs.")
                else:
                    prop_nas = round(count_nas / df.count(), 5)
                    print("      Proportion of NaNs:", prop_nas)
                    if prop_nas < threshold_nas:
                        df = df.dropna(subset=[col])
                        print("      Column cleaned.")
                    else:
                        raise ValueError("      Too many NaNs, check source.")
        print("   Table cleaned!")

        return df

    @staticmethod
    def concise_status_names(df, status_col, new_status_col):
        """
            Replaces the status names in a DataFrame column with more concise names.

            Args:
               - df (DataFrame): The input DataFrame.
               - status_col (str): The name of the column containing the original status names.
               - new_status_col (str): The name of the new column to store the concise status names.

            Returns:
               - DataFrame: The input DataFrame with the status names replaced by more concise names.

        """
        df = df.withColumn(new_status_col, F.regexp_replace(status_col, '  *', '_'))
        for k, v in MSISDN_base.concise_status_names.items():
            df = df.withColumn(new_status_col, F.regexp_replace(new_status_col, k, v))
        return df

    @staticmethod
    def drop_columns(df, columns):
        pass

    @staticmethod
    def drop_temp_cols(df, initial_cols_to_drop):
        """
            Drop temporary columns from a DataFrame.

            Parameters:
               - df (pyspark.DataFrame): The DataFrame from which the columns will be dropped.
               - initial_cols_to_drop (list): A list of column names to be dropped in addition to the temporary columns.

            Returns:
               - pyspark.DataFrame: The DataFrame with the specified columns dropped.
        """

        new_cols_to_drop = [x for x in df.columns if x.startswith("temp_")]
        cols_to_drop = initial_cols_to_drop + new_cols_to_drop

        # check if value is in df.columns
        for col in cols_to_drop:
            if col not in df.columns:
                cols_to_drop.remove(col)

        df = df.drop(*cols_to_drop)

        return df

    @staticmethod
    def w_unbounded_preceding_v1(col_MSISDN, col_DATE):
        """
            Creates a Window specification with unbounded preceding rows up to and including the current row based on a specified column.

            Args:
                col_MSISDN (str): The name of the column used for partitioning the data.
                col_DATE (str): The name of the column used for ordering the data within each partition.

            Returns:
                WindowSpec: A Window specification with unbounded preceding rows up to and including the current row.        
        """
        w = (
            Window()
            .partitionBy(F.col(col_MSISDN))
            .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
            .rangeBetween(Window.unboundedPreceding, 0)
        )

        return w

    @staticmethod
    def w_unbounded_preceding_v2(col_MSISDN, col_DATE):

        """
            Creates a Window specification with unbounded preceding rows up to the current row based on a specified column.

            Args:
               - col_MSISDN (str): The name of the column used for partitioning the data.
               - col_DATE (str): The name of the column used for ordering the data within each partition.

            Returns:
               - WindowSpec: A Window specification with unbounded preceding rows up to the current row.

        """

        w = (
            Window()
            .partitionBy(F.col(col_MSISDN))
            .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
            .rangeBetween(Window.unboundedPreceding, -1)
        )

        return w

    @staticmethod
    def w_unbounded_following(col_MSISDN, col_DATE):
        """
            Create a window specification with unbounded following.

            Parameters:
               - col_MSISDN (str): The name of the column used for partitioning the window. It specifies the groups or partitions
                                within which the window function will be applied.
               - col_DATE (str): The name of the column used for ordering the window. It determines the order in which the rows
                                will be included in the window frame.

            Returns:
               - pyspark.sql.Window: A PySpark Window specification with the defined partitioning, ordering, and range boundaries.
        """

        w = (
            Window()
            .partitionBy(F.col(col_MSISDN))
            .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
            .rangeBetween(0, Window.unboundedFollowing)
        )

        return w

    @staticmethod
    def w_unbounded_preceding_v1(col_MSISDN, col_DATE):
        """
            Creates a Window specification with unbounded preceding rows up to and including the current row based on a specified column.

            Args:
                col_MSISDN (str): The name of the column used for partitioning the data.
                col_DATE (str): The name of the column used for ordering the data within each partition.

            Returns:
                WindowSpec: A Window specification with unbounded preceding rows up to and including the current row.

        """
        w = (
            Window()
            .partitionBy(F.col(col_MSISDN))
            .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
            .rangeBetween(Window.unboundedPreceding, 0)
        )

        return w

    @staticmethod
    def w_unbounded_preceding_v2(col_MSISDN, col_DATE):
        """
            Creates a Window specification with unbounded preceding rows up to the row immediately before the current row based on a specified column.

            Args:
                col_MSISDN (str): The name of the column used for partitioning the data.
                col_DATE (str): The name of the column used for ordering the data within each partition.

            Returns:
                WindowSpec: A Window specification with unbounded preceding rows up to the row immediately before the current row.
        """
        w = (
            Window()
            .partitionBy(F.col(col_MSISDN))
            .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
            .rangeBetween(Window.unboundedPreceding, -1)
        )

        return w

    @staticmethod
    def w_unbounded_following(col_MSISDN, col_DATE):
        """
            Create a window specification with unbounded following.

            Parameters:
               - col_MSISDN (str): The name of the column used for partitioning the window. It specifies the groups or partitions
                                within which the window function will be applied.
               - col_DATE (str): The name of the column used for ordering the window. It determines the order in which the rows
                                will be included in the window frame.

            Returns:
               - pyspark.sql.Window: A PySpark Window specification with the defined partitioning, ordering, and range boundaries.
        """
        w = (
            Window()
            .partitionBy(F.col(col_MSISDN))
            .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
            .rangeBetween(0, Window.unboundedFollowing)
        )

        return w

    # TODO put load sc_dict and tac in entity concerned then delete from harcoded adm and sc conf
    @staticmethod
    def load_sc_dict():
        sc_dict = Utils.spark.read.csv(sc_conf.offer_dict_path, sep=";", header=True)
        for col in sc_dict.columns:
            sc_dict = sc_dict.withColumnRenamed(col, col.lower())
        sc_dict = sc_dict.withColumnRenamed('data_go', 'data_gb')
        return sc_dict

    @staticmethod
    def load_sc_merge():
        pass

    @staticmethod
    def load_tac_dict():
        tac_df = Utils.spark.read.parquet(f'{AdmConf.tac_dict_path}')
        return tac_df

    @staticmethod
    def load_adm(date):
        date_loading = Utils.process_date(date)
        adm_df = Utils.spark.read.option("delimiter", ";").csv(f"{AdmConf.path}/adm/{date_loading}.csv", header=True)
        adm_df = adm_df.withColumn("date", F.lit(date))
        adm_df = adm_df.withColumnRenamed("MSISDN", "msisdn")
        return adm_df

    @staticmethod
    def filter_date(df, date_col, date):
        df = df.filter(F.col(date_col) >= date)
        return df

    @staticmethod
    def load_parquet(path):
        return Utils.spark.read.parquet(path)

    @staticmethod
    def process_date(date):
        return ''.join(date.split('-'))

    @staticmethod
    def load_adm_tuples():
        adm_tuples = []
        for i in range(len(AdmConf.adm_dates) - 1):
            adm = Utils.load_adm(Utils.process_date(AdmConf.adm_dates[i]))
            update_adm = Utils.load_adm(Utils.process_date(AdmConf.adm_dates[i + 1]))
            adm_tuples.append((adm, update_adm))
        return adm_tuples
