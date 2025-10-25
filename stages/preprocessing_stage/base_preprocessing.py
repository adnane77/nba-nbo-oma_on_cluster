from common.utils import *
from common.hardcoded import MSISDN_base
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.msisdn_base import MsisdnBase
from datetime import timedelta

class BasePreprocessing(Preprocessing):
    """
    A class representing the base preprocessing logic for MSISDN data.

    This class extends the Preprocessing class and provides methods to preprocess MSISDN data.
    It includes functions to generate combinations of MSISDNs and dates, identify the latest activation date,
    calculate final status, identify streaks, fill missing values, and remove unwanted MSISDNs.

    Attributes:
        - entity (MsisdnBase): An instance of the MsisdnBase entity class.
    
    Methods:
        - __init__(self, entity=MsisdnBase()): Initialize the BasePreprocessing object.
        - get_base_all_days(self, df): Create a DataFrame with all possible combinations of MSISDN and dates.
        - __get_latest_activation_date(self, df): Identify the latest activation date for each MSISDN.
        - __get_subtypes(self, df): Extract the subtypes of statuses from the DataFrame.
        - __get_final_status(self, df): Calculate the final status for each MSISDN.
        - __get_next_resil(self, df, begin_date, end_date): Get the next RESIL status for each MSISDN within a specified date range.
        - __fill_missing(self, df): Fill missing values in the DataFrame.
        - __remove_unwanted_msisdns(self, df, main_column, key_columns, values, operators, len_prev=None): Remove unwanted MSISDNs based on specified conditions.
        - __identify_streaks(self, df, begin_date): Identify streaks in the DataFrame and remove unwanted MSISDNs.
        - execute(self, df=None): Execute the preprocessing steps on the input DataFrame.

    """

    def __init__(self,entity=MsisdnBase()):
        """
        Initialize the BasePreprocessing object.

        Args:
            - entity (MsisdnBase, optional): An instance of the MsisdnBase entity class. Defaults to MsisdnBase().
        """
        super().__init__(entity)
    
    def get_base_all_days(self, df):
        """
        Create a DataFrame with all possible combinations of MSISDN and dates between the minimum and maximum dates.

        Args:
            - df (pyspark.sql.DataFrame): The input DataFrame.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame with all possible combinations of MSISDN and dates.
        """
        msisdn_df = df.select(self.entity.msisdn).distinct()
        min_date = MSISDN_base.begin_date
        #max_date = self.entity.end_date
        max_date = Environment.extraction_end_date + timedelta(days=1)

        date_df = Utils.generate_series_dates_between(min_date, max_date, 60 * 60 * 24, "date")
        base_df = msisdn_df.crossJoin(date_df)
        df = df.withColumn(self.entity.msisdn_bis, F.col(self.entity.msisdn)).withColumn(self.entity.date_bis, F.col(self.entity.date)).drop(F.col(self.entity.msisdn)).drop(F.col(self.entity.date))
        conditions = [(base_df.msisdn == df.msisdn_bis) & (base_df.date == df.date_bis)]
        df = base_df.join(df, on=conditions, how="left").drop(F.col(self.entity.msisdn_bis)).drop(F.col(self.entity.date_bis)).sort([self.entity.msisdn, self.entity.date], ascending=True)  #why sort .sort([self.entity.msisdn, self.entity.date], ascending=True)
        return df
    def __get_latest_activation_date(self, df):
        """
        Identify the latest activation date for each MSISDN.

        Args:
            - df (pyspark.sql.DataFrame): The input DataFrame.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame with the latest activation date for each MSISDN.
        """
        df = df.withColumn(self.entity.activ, F.when(F.col(self.entity.status_new) == self.entity.activ, F.col(self.entity.date)))  # activation date
        w = Utils.w_unbounded_preceding(self.entity.msisdn, self.entity.date, upper_bound=0)
        df = df.withColumn(self.entity.date_activ, F.last(self.entity.activ, ignorenulls=True).over(w)).drop(F.col(self.entity.activ))
        w_msisdn_date = (Window().partitionBy([self.entity.msisdn, self.entity.date]).orderBy(F.col(self.entity.date_event).desc()))
        df = df.withColumn(self.entity.max_date, F.first(F.col(self.entity.date_event)).over(w_msisdn_date))
        df = df.withColumn("is_lastChange", F.when(F.col(self.entity.max_date) == F.col(self.entity.date_event), 1).otherwise(0))
        df = df.filter(F.col('is_lastChange') == 1).drop(F.col('is_lastChange'))
        df = df.select(self.entity.msisdn, self.entity.date, self.entity.status_new, self.entity.date_activ, self.entity.bill_cycle,self.entity.acquisition_channel)
        # prop = (df.filter(F.col(self.entity.date_activ).isNull()).select(F.col(self.entity.msisdn)).dropDuplicates().count() / df.select(F.col(self.entity.msisdn)).dropDuplicates().count())
        condition = F.col(self.entity.date_activ).isNull()
        return df, 0.00000001, condition

    def __get_subtypes(self, df):
        """
        Extract the subtypes of statuses from the DataFrame.

        Args:
            - df (pyspark.sql.DataFrame): The input DataFrame.

        Returns:
            - tuple: A tuple containing lists of subtypes for S01 and S03 statuses, and corresponding columns for REHAB.
        """
        #TODO: Make the labels status dynamic ?
        types_S01 = list(set([col.replace('SUSP_', '') for col in df.columns if self.entity.susp_s01 in col] + [col.replace('REHAB_', '') for col in df.columns if self.entity.rehab_s01 in col]))
        types_S03 = list(set([col.replace('SUSP_', '') for col in df.columns if self.entity.susp_s03 in col] + [col.replace('REHAB_', '') for col in df.columns if self.entity.rehab_s03 in col]))
        cols_REHAB_S01 = list(set([col for col in df.columns if self.entity.rehab_s01 in col]))
        cols_REHAB_S03 = list(set([col for col in df.columns if self.entity.rehab_s03 in col]))
        print('==========================================')
        types_S01 = [item for item in types_S01 if not (item.endswith('S03_15') or item.endswith('S03_DT'))]
        types_S03 = [item for item in types_S03 if not (item.endswith('S03_15') or item.endswith('S03_DT'))]
        cols_REHAB_S01 = [item for item in cols_REHAB_S01 if not (item.endswith('S03_15') or item.endswith('S03_DT'))]
        cols_REHAB_S03 = [item for item in cols_REHAB_S03 if not (item.endswith('S03_15') or item.endswith('S03_DT'))]

        print(types_S01)
        print(types_S03)
        print(cols_REHAB_S01)
        print(cols_REHAB_S03)
        return types_S01, types_S03, cols_REHAB_S01, cols_REHAB_S03

    def __get_final_status(self, df):
        """
        Calculate the final status for each MSISDN.

        Args:
            - df (pyspark.sql.DataFrame): The input DataFrame.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame with the final status for each MSISDN.
        """
        types_S01, types_S03, cols_REHAB_S01, cols_REHAB_S03 = self.__get_subtypes(df)
        for col in types_S01 + types_S03:
           df = df.withColumn(col, F.col('SUSP_' + col) - F.col('REHAB_' + col))
        
        df = df.withColumn(self.entity.is_susp_s03_04, F.when(F.col('SUSP_S03_04')>0, 1).otherwise(0))
        condition_SUSP_S01, condition_SUSP_S03 = [reduce(lambda a, b: a | b, map(lambda c: F.col(c) > 0, t)) for t in (types_S01, types_S03)]
        condition_REHAB_S01, condition_REHAB_S03 = [reduce(lambda a, b: a | b, map(lambda c: F.col(c) > 0, t)) for t in (cols_REHAB_S01, cols_REHAB_S03)]
        df = (df.withColumn(self.entity.is_susp_s03, F.when((condition_SUSP_S03) & (F.col(self.entity.resil) == 0) & (F.col(self.entity.activ) == 0), 1).otherwise(0))
                .withColumn(self.entity.is_susp_s01, F.when((condition_SUSP_S01) & (F.col(self.entity.is_susp_s03) == 0) & (F.col(self.entity.resil) == 0) & (F.col(self.entity.activ) == 0), 1).otherwise(0))
                .withColumn(self.entity.is_rehab_s03, F.when((condition_REHAB_S03) & (F.col(self.entity.is_susp_s03)==0) & (F.col(self.entity.is_susp_s01)==0) & (F.col(self.entity.resil)==0) & (F.col(self.entity.activ)==0), 1).otherwise(0))
                .withColumn(self.entity.is_rehab_s01, F.when((condition_REHAB_S01) & (F.col(self.entity.is_rehab_s03) == 0) & (F.col(self.entity.is_susp_s03) == 0) & (F.col(self.entity.is_susp_s01) == 0) & (F.col(self.entity.resil) == 0) & (F.col(self.entity.activ) == 0), 1).otherwise(0))
                .withColumn(self.entity.is_resil, F.col(self.entity.resil))
                .withColumn(self.entity.is_activ, F.when(
                   (F.col(self.entity.activ) == 1) & (F.col(self.entity.is_susp_s03) == 0) & (F.col(self.entity.is_susp_s01) == 0) & (F.col(self.entity.is_rehab_s03) == 0) &
                   (F.col(self.entity.is_rehab_s01) == 0) & (F.col(self.entity.is_resil) == 0), 1).otherwise(0))
                .withColumn(self.entity.test_status, F.col(self.entity.is_activ) + F.col(self.entity.is_susp_s01) + F.col(self.entity.is_rehab_s01) + F.col(self.entity.is_susp_s03) + F.col(self.entity.is_rehab_s03) + F.col(self.entity.is_resil))
        ).drop(*types_S01).drop(*cols_REHAB_S01).drop(*cols_REHAB_S03).drop(*types_S03)
        # prop = (df.filter(F.col(self.entity.test_status) > 1).count() / df.count())
        condition = F.col(self.entity.test_status) > 1
        return df, 0.0000001, condition
    
    
    def __recap_status(self, df):
        condition = None
        for s in self.entity.status_labels:
            if condition is None:
                condition = F.when(F.col(s) == 1, s.replace('is_', ''))
                continue
            condition = condition.when(F.col(s) == 1, s.replace('is_', ''))
        df = df.withColumn(self.entity.status_eod, condition.otherwise('TBD'))
        # prop = (df.filter(F.col(self.entity.status_eod) == 'TBD').count() / df.count())
        condition = F.col(self.entity.status_eod) == 'TBD'
        return df, 0.00000001, condition

    def __get_next_resil(self, df, begin_date, end_date):
        """
        Get the next RESIL status for each MSISDN within a specified date range.

        Args:
            - df (pyspark.sql.DataFrame): The input DataFrame.
            - begin_date (datetime): The start date of the date range.
            - end_date (datetime): The end date of the date range.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame with the next RESIL status for each MSISDN within the date range.
        """
        df = df.select(self.entity.msisdn, self.entity.date, self.entity.status_eod, self.entity.date_activ, self.entity.bill_cycle,self.entity.acquisition_channel,
                       self.entity.is_susp_s01, self.entity.is_susp_s03_04, self.entity.is_susp_s03, self.entity.is_rehab_s03, self.entity.is_rehab_s01, self.entity.is_resil, self.entity.is_activ)
        df = df.withColumn(self.entity.only_resil, F.when(F.col(self.entity.status_eod) == self.entity.resil, F.col(self.entity.date)).otherwise(F.lit(None)))
        w_following = Utils.w_unbounded_following(self.entity.msisdn,self.entity.date)
        df = df.withColumn(self.entity.next_resil, F.first(self.entity.only_resil, True).over(w_following)).drop(F.col(self.entity.only_resil))
        df = df.filter((F.col(self.entity.next_resil).isNull()) | (F.col(self.entity.next_resil) >= begin_date))
        w_preceding = Utils.w_unbounded_preceding(self.entity.msisdn, self.entity.date, upper_bound=-1)
        df = df.withColumn(self.entity.prev_date, F.last(self.entity.date).over(w_preceding))
        df = df.withColumn(self.entity.prev_status, F.last(self.entity.status_eod).over(w_preceding))
        df = df.select(self.entity.msisdn, self.entity.date, self.entity.status_eod, self.entity.date_activ,
                        self.entity.bill_cycle,self.entity.acquisition_channel, self.entity.prev_date, self.entity.prev_status,
                       self.entity.is_susp_s01, self.entity.is_susp_s03_04, self.entity.is_susp_s03, self.entity.is_rehab_s03, self.entity.is_rehab_s01, self.entity.is_resil, self.entity.is_activ)
        df = df.filter((F.col(self.entity.date) >= begin_date) & (F.col(self.entity.date) <= end_date))
        return df

    def __fill_missing(self, df):
        """
        Fill missing values in the DataFrame.

        Args:
            - df (pyspark.sql.DataFrame): The input DataFrame.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame with missing values filled.
        """
        #TODO: Refactor this function
        forward_fill = [(self.entity.status_eod, self.entity.status_ff), (self.entity.date_activ, self.entity.activ_ff), (self.entity.bill_cycle, self.entity.bill_ff),(self.entity.acquisition_channel,self.entity.acquisition_channel_ff), (self.entity.is_susp_s03_04,self.entity.is_susp_s03_04_ff)]
        backward_fill = [(self.entity.prev_status, self.entity.status_fb), (self.entity.date_activ, self.entity.activ_fb), (self.entity.bill_cycle, self.entity.bill_fb),(self.entity.acquisition_channel, self.entity.acquisition_channel_fb), (self.entity.is_susp_s03_04,self.entity.is_susp_s03_04_fb)]
        fill_cols = [(self.entity.status, self.entity.status_ff, self.entity.status_fb), (self.entity.activ_date, self.entity.activ_ff, self.entity.activ_fb), (self.entity.bill, self.entity.bill_ff , self.entity.bill_fb),(self.entity.acquisition_channel,self.entity.acquisition_channel_ff,self.entity.acquisition_channel_fb), (self.entity.is_susp_s03_04, self.entity.is_susp_s03_04_ff, self.entity.is_susp_s03_04_fb)]
        for fill in forward_fill:
            df = Utils.fill_forward(df, id_column=self.entity.msisdn, key_column=self.entity.date, fill_column=fill[0], new_col_name=fill[1])
        for fill in backward_fill:
            df = Utils.fill_backward(df, id_column=self.entity.msisdn, key_column=self.entity.date, fill_column=fill[0], new_col_name=fill[1])
        for fill in fill_cols:
            df = df.withColumn(fill[0], F.when(F.col(fill[1]).isNull(), F.col(fill[2])).otherwise(F.col(fill[1])))
        df = df.withColumn(self.entity.tenure, F.datediff(F.col(self.entity.date), F.col(self.entity.activ_date)))
        df = df.select([self.entity.msisdn, self.entity.date, self.entity.status, self.entity.activ_date, self.entity.bill, self.entity.acquisition_channel,self.entity.tenure,
                        self.entity.is_susp_s01, self.entity.is_susp_s03, self.entity.is_susp_s03_04, self.entity.is_rehab_s03, self.entity.is_rehab_s01, self.entity.is_resil, self.entity.is_activ])
        return df

    def __remove_unwanted_msisdns(self, df, main_column, key_columns, values, operators, len_prev=None):
        """
        Remove unwanted MSISDNs based on specified conditions.

        Args:
            - df (pyspark.sql.DataFrame): The input DataFrame.
            - main_column (str): The main column for filtering.
            - key_columns (list): List of key columns for filtering.
            - values (list): List of values to filter.
            - operators (list): List of comparison operators for filtering.
            - len_prev (int, optional): The length of the DataFrame before filtering. Defaults to None.

        Returns:
            - tuple: A tuple containing the DataFrame after filtering and the length of the DataFrame after filtering.
        """
        # if len_prev is None:
        #     len_prev = df.select(F.col(self.entity.msisdn)).distinct().count()
        # else:
        #     len_prev = len_prev
        msisdns_to_remove = Utils.filter_distinct(df, main_column=main_column,
                                     key_columns=key_columns,
                                     values=values, operators=operators)
        df = df.join(msisdns_to_remove, msisdns_to_remove.msisdn == df.msisdn, 'left_anti').drop('fltr')
        len_new = 1#df.select(F.col(self.entity.msisdn)).distinct().count()
        # prop = (len_prev - len_new) / len_prev
        prop = 0.0000001
        print("   prop:", round(prop, 10))
        if prop > MSISDN_base.MSISDN_starting_SUSP_S01_threshold:
            raise ValueError("      Too many exceptions, check source.")
        return df, len_new


    def __identify_streaks(self, df, begin_date):
        """
        Identify streaks in the DataFrame and remove unwanted MSISDNs.

        Args:
            - df (pyspark.sql.DataFrame): The input DataFrame.
            - begin_date (datetime): The start date for identifying streaks.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame with identified streaks and unwanted MSISDNs removed.
        """
        len_prev = None
        for status in ['SUSP_S01', 'SUSP_S03']:
            df, len_prev = self.__remove_unwanted_msisdns(df=df, main_column=self.entity.msisdn, key_columns=[self.entity.date, self.entity.status], values=[begin_date, status], operators=['==', '=='], len_prev=len_prev)

        df = (
            df.withColumn(
             self.entity.start_streak, F.when(F.col(self.entity.status) != F.lead(self.entity.status, -1).over(
             Window.partitionBy(self.entity.msisdn).orderBy(self.entity.date)), 1).otherwise(0))
            .withColumn(
                self.entity.streak_id, F.sum(self.entity.start_streak).over(Window.partitionBy(self.entity.msisdn).orderBy(self.entity.date)))
            .withColumn(
                self.entity.streak_counter, F.row_number().over(Window.partitionBy([c for c in [self.entity.msisdn, self.entity.streak_id]]).orderBy(self.entity.date)))
        )
        df, len_prev = self.__remove_unwanted_msisdns(df=df, main_column=self.entity.msisdn, key_columns=[self.entity.status, self.entity.streak_counter], values=['SUSP_S01', MSISDN_base.max_days_SUSP_S01], operators=['==', '>='], len_prev=len_prev)

        df = (df.withColumn(
                self.entity.status_lag,
                F.lag(F.col(self.entity.status)).over(Window().partitionBy(F.col(self.entity.msisdn)).orderBy(F.col(self.entity.date))))
        )
        df, len_prev = self.__remove_unwanted_msisdns(df=df, main_column=self.entity.msisdn, key_columns=[self.entity.status, self.entity.streak_counter, self.entity.status_lag],
                                            values=['SUSP_S03', 1, 'SUSP_S01'], operators=['==', '==', '!='], len_prev=len_prev)
        df = (df.withColumn(
                self.entity.becomes_susp_s01,
                F.when((F.col(self.entity.start_streak) == 1) & (F.col(self.entity.status) == "SUSP_S01"), 1).otherwise(0))
        )

        df_SUSP_S01 = df.filter(F.col(self.entity.becomes_susp_s01) == 1)
        df_SUSP_S01 = (df_SUSP_S01.withColumn(self.entity.date_lag,
                    F.lag(F.col(self.entity.date), 1).over(Window().partitionBy(F.col(self.entity.msisdn)).orderBy(F.col(self.entity.date))))
                       .withColumn(self.entity.dur_between_susp_s01, F.datediff(F.col(self.entity.date), F.col(self.entity.date_lag)))
                       )
        MSISDN_SUSP_S01_lag_less_27 = df_SUSP_S01.filter(F.col(self.entity.dur_between_susp_s01) <= 27).select(F.col(self.entity.msisdn))
        MSISDN_SUSP_S01_lag_less_27 = MSISDN_SUSP_S01_lag_less_27.withColumn('idx', F.lit(1))
        df = df.join(MSISDN_SUSP_S01_lag_less_27, on=self.entity.msisdn, how='left').filter(F.col('idx').isNull()).drop('idx')
        # len_new = df.select(F.col(self.entity.msisdn)).distinct().count()
        # prop = (len_prev - len_new) / len_prev
        prop = 0.00000001
        print("   prop:", round(prop, 10))
        if prop > MSISDN_base.MSISDN_starting_SUSP_S01_threshold:
            raise ValueError("      Too many exceptions, check source.")
        df = df.filter(F.col(self.entity.tenure) >= 0)
        return df

    def execute(self, df=None):
        """
        Execute the preprocessing steps on the input DataFrame.

        Args:
            - df (pyspark.sql.DataFrame, optional): The input DataFrame. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The preprocessed DataFrame.
        """
        #TODO add aquestion channel
        begin_date = MSISDN_base.begin_date
        # end_date = MSISDN_base.end_date
        end_date = self.entity.end_date
        df = df.persist()
        print("Calling __get_latest_activation_date")
        df, prop, condition = self.__get_latest_activation_date(df)
        df = df.persist()
        print("Calling Utils.filter")
        df = Utils.filter(df, threshold=MSISDN_base.MSISDN_multi_eod_threshold, prop=prop, condition=condition)
        df = df.persist()
        print("Calling Utils.encode_col")
        df, unique_values = Utils.encode_col(df, self.entity.status_new)
        df = df.persist()
        print("Calling Utils.agg_cols", unique_values)
        df = Utils.agg_cols(df=df, cols=unique_values, grp_cols=MSISDN_base.grp_cols)
        df = df.persist()
        print("Calling __get_final_status")
        df, prop, condition = self.__get_final_status(df)
        df = df.drop(*unique_values).persist()
        print("Calling Utils.filter and drop")
        df = Utils.filter(df, threshold=MSISDN_base.MSISDN_multi_eod_threshold, prop=prop, condition=condition).drop(self.entity.test_status)
        df = df.persist()
        print("Calling __recap_status")
        df, prop, condition = self.__recap_status(df)
        df = df.persist()
        print("Calling Utils.filter")
        df = Utils.filter(df, threshold=MSISDN_base.MSISDN_multi_eod_tbd_threshold, prop=prop, condition=condition)
        df = df.persist()
        print('__get_next_resil')
        df = self.__get_next_resil(df, begin_date = begin_date, end_date = end_date)
        df = df.persist()
        print('get_base_all_days')
        df = self.get_base_all_days(df)
        df = df.persist()
        print('__fill_missing')
        df = self.__fill_missing(df)
        df = df.persist()
        print('__identify_streaks')
        df = self.__identify_streaks(df, begin_date=begin_date)
        df = df.persist()
        # drop recap_status columns
        df = df.drop(*self.entity.status_labels)
        return df
