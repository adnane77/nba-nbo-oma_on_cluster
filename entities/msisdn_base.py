#TODO delete unwanted comments
from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma, DataSource
from common.utils import Utils
from common.hardcoded import Environment
import datetime


class MsisdnBase(DataSourceOma):
    """
        Class representing the 'msisdn_base' data source.

        Attributes:
           - name (str): The name of the data source.
           - delimiter (str): The delimiter used in the data source.
           - struct_type (dict): Dictionary containing column names and their corresponding data types.
           - co_id (str): The 'co_id' column name.
           - msisdn (str): The 'msisdn' column name.
           - status_eod (str): The 'status_EOD' column name.
           - date (str): The 'date' column name.
           - msisdn_bis (str): The 'msisdn_bis' column name.
           - date_bis (str): The 'date_bis' column name.
           - activ (str): The 'ACTIV' column name.
           - resil (str): The 'RESIL' column name.
           - status_new (str): The 'status_new' column name.
           - date_activ (str): The 'date_ACTIV' column name.
           - max_date (str): The 'max_date' column name.
           - date_event (str): The 'date_event' column name.
           - susp_s01 (str): The 'SUSP_S01' column name.
           - susp_s03 (str): The 'SUSP_S03' column name.
           - rehab_s01 (str): The 'REHAB_S01' column name.
           - rehab_s03 (str): The 'REHAB_S03' column name.
           - only_resil (str): The 'only_RESIL' column name.
           - next_resil (str): The 'next_RESIL' column name.
           - prev_date (str): The 'prev_DATE' column name.
           - prev_status (str): The 'prev_STATUS' column name.
           - bill_cycle (str): The 'bill_cycle' column name.
           - acquisition_channel (str): The 'acquisition_channel' column name.
           - bill (str): The 'bill' column name.
           - tenure (str): The 'TENURE' column name.
           - activ_date (str): The 'ACTIV_date' column name.
           - start_streak (str): The 'start_streak' column name.
           - status (str): The 'status' column name.
           - streak_id (str): The 'streak_ID' column name.
           - streak_counter (str): The 'streak_counter' column name.
           - status_lag (str): The 'status_lag' column name.
           - becomes_susp_s01 (str): The 'BECOMES_SUSP_S01' column name.
           - date_lag (str): The 'DATE_LAG' column name.
           - dur_between_susp_s01 (str): The 'DUR_BETWEEN_SUSP_S01' column name.
           - status_ff (str): The 'status_ff' column name.
           - status_fb (str): The 'status_fb' column name.
           - activ_ff (str): The 'ACTIV_ff' column name.
           - activ_fb (str): The 'ACTIV_fb' column name.
           - bill_ff (str): The 'bill_ff' column name.
           - bill_fb (str): The 'bill_fb' column name.
           - co_id_ff (str): The 'co_id_ff' column name.
           - co_id_fb (str): The 'co_id_fb' column name.
           - acquisition_channel_ff (str): The 'acquisition_channel_ff' column name.
           - acquisition_channel_fb (str): The 'acquisition_channel_fb' column name.
           - is_susp_s01 (str): The 'IS_SUSP_S01' column name.
           - is_susp_s03 (str): The 'IS_SUSP_S03' column name.
           - is_susp_s03_04 (str): The 'IS_SUSP_S03_04' column name.
           - is_susp_s03_04_ff (str): The 'IS_SUSP_S03_04_ff' column name.
           - is_susp_s03_04_fb (str): The 'IS_SUSP_S03_04_fb' column name.
           - is_resil (str): The 'is_RESIL' column name.
           - is_activ (str): The 'is_ACTIV' column name.
           - is_rehab_s03 (str): The 'is_REHAB_S03' column name.
           - is_rehab_s01 (str): The 'is_REHAB_S01' column name.
           - id_susp (str): The 'ID_SUSP' column name.
           - days_since_last_susp_s01_3m (str): The 'DAYS_SINCE_LAST_SUSP_S01_3M' column name.
           - becomes_rehab_s01 (str): The 'BECOMES_REHAB_S01' column name.
           - id_rehab (str): The 'ID_REHAB' column name.
           - days_since_last_rehab_s01_3m (str): The 'DAYS_SINCE_LAST_REHAB_S01_3M' column name.
           - count_susp_s01_3m (str): The 'COUNT_SUSP_S01_3M' column name.
           - count_susp_s01_2m (str): The 'COUNT_SUSP_S01_2M' column name.
           - count_susp_s01_1m (str): The 'COUNT_SUSP_S01_1M' column name.
           - count_susp_s01_all (str): The 'COUNT_SUSP_S01_all' column name.
           - temp_is_susp_s01_d1 (str): The 'temp_IS_SUSP_S01_D-1' column name.
           - temp_cum_sum_day_susp_s01_d1 (str): The 'temp_CUM_SUM_DAY_SUSP_S01_D-1' column name.
           - temp_consec_days_susp_s01 (str): The 'temp_CONSEC_DAYS_SUSP_S01' column name.
           - index (str): The 'index' column name.
           - test_status (str): The 'test_status' column name.
           - encoded_status (list): List of encoded status names.
           - dict_cols (dict): Dictionary containing column mappings.
           - status_labels (list): List of status labels.
           - drop_columns (list): List of columns to be dropped.
           - min_date (datetime.date): Minimum date value for reference.
        """
    name = 'msisdn_base'
    delimiter = '|'
    struct_type = {
        'co_id': LongType(),
        'msisdn': LongType(),
        'bill_cycle': LongType(),
        'date_event': StringType(),
        'status': StringType(),
        'acquisition_channel': StringType()}
    co_id = 'co_id'
    msisdn = "msisdn"
    status_eod = "status_EOD"
    date = "date"
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    activ = "ACTIV"
    resil = "RESIL"
    status_new = "status_new"
    date_activ = "date_ACTIV"
    max_date = "max_date"
    date_event = 'date_event'
    susp_s01 = 'SUSP_S01'
    susp_s03 = 'SUSP_S03'
    rehab_s01 = 'REHAB_S01'
    rehab_s03 = 'REHAB_S03'
    only_resil = 'only_RESIL'
    next_resil = 'next_RESIL'
    prev_date = "prev_DATE"
    prev_status = 'prev_STATUS'
    bill_cycle = "bill_cycle"
    acquisition_channel = 'acquisition_channel'
    bill = "bill"
    tenure = "TENURE"
    activ_date = 'ACTIV_date'
    start_streak = "start_streak"
    status = "status"
    streak_id = "streak_ID"
    streak_counter = "streak_counter"
    status_lag = "status_lag"
    becomes_susp_s01 = "BECOMES_SUSP_S01"
    date_lag = "DATE_LAG"
    dur_between_susp_s01 = "DUR_BETWEEN_SUSP_S01"
    status_ff = 'status_ff'
    status_fb = "status_fb"
    activ_ff = 'ACTIV_ff'
    activ_fb = 'ACTIV_fb'
    bill_ff = 'bill_ff'
    bill_fb = 'bill_fb'
    co_id_ff = 'co_id_ff'
    co_id_fb = 'co_id_fb'
    acquisition_channel_ff = 'acquisition_channel_ff'
    acquisition_channel_fb = 'acquisition_channel_fb'
    is_susp_s01 = "IS_SUSP_S01"
    is_susp_s03 = "IS_SUSP_S03"
    is_susp_s03_04 = "IS_SUSP_S03_04"
    is_susp_s03_04_ff = "IS_SUSP_S03_04_ff"
    is_susp_s03_04_fb = "IS_SUSP_S03_04_fb"
    is_resil = "is_RESIL"
    is_activ = "is_ACTIV"
    is_rehab_s03 = "is_REHAB_S03"
    is_rehab_s01 = "is_REHAB_S01"
    id_susp = "ID_SUSP"
    days_since_last_susp_s01_3m = "DAYS_SINCE_LAST_SUSP_S01_3M"
    becomes_rehab_s01 = "BECOMES_REHAB_S01"
    id_rehab = "ID_REHAB"
    days_since_last_rehab_s01_3m = "DAYS_SINCE_LAST_REHAB_S01_3M"
    count_susp_s01_3m = "COUNT_SUSP_S01_3M"
    count_susp_s01_2m = "COUNT_SUSP_S01_2M"
    count_susp_s01_1m = "COUNT_SUSP_S01_1M"
    count_susp_s01_all = "COUNT_SUSP_S01_all"
    temp_is_susp_s01_d1 = "temp_IS_SUSP_S01_D-1"
    temp_cum_sum_day_susp_s01_d1 = "temp_CUM_SUM_DAY_SUSP_S01_D-1"
    temp_consec_days_susp_s01 = "temp_CONSEC_DAYS_SUSP_S01"
    index = "index"
    test_status = 'test_status'
    encoded_status = ['S03_01', 'S03_05', 'S01_07', 'S03_06', 'S03_03', 'S03_00', 'S03_02', 'S01_14', 'S01_09',
                      'S01_02', 'S01_04',
                      'S01_03', 'S03_07',  'S01_01', 'S03_04', 'S01_05', 'S03_EE', 'S01_00']

    dict_cols = {"msisdn": "msisdn", "status_EOD": "status_EOD", "date": "date", "msisdn_bis": "msisdn_bis"}
    status_labels = ['is_ACTIV', 'is_SUSP_S01', 'is_REHAB_S01', 'is_SUSP_S03', 'is_REHAB_S03', 'is_RESIL']
    drop_columns = ['start_streak', 'streak_ID', 'status_lag', 'BECOMES_SUSP_S01', 'BECOMES_REHAB_S01', 'ID_SUSP',
                    'ID_REHAB', 'IS_SUSP_S01_3M', 'IS_SUSP_S01_2M', 'IS_SUSP_S01_1M']

    # min_date = datetime.date(2022,)

    def __init__(self, old=False):
        """
        Constructor method initializing the 'MsisdnBase' class.

        Args:
           - old (bool, optional): If True, the 'co_id' column will be removed from the struct_type. Defaults to False.
        """
        super().__init__()
        if old:
            self.struct_type.pop(self.co_id)

    def get_table_schema(self, struct_type):
        """
        Retrieves the table schema as a StructType list of columns using struct_type information.

        Args:
           - struct_type (dict): Dictionary containing column names and their corresponding data types.

        Returns:
           - StructType: The schema of the table.
        """
        # Added to resolve co_id column not inside of any data source before this date
        if self.end_date < datetime.date(2023, 4, 10):
            struct_type.pop(self.co_id)

        table_schema = StructType(
            [StructField(keys, values) for keys, values in struct_type.items()]
        )
        return table_schema

    def load_raw_data(self, co_id=None):
        """
        Loads raw data from the 'msisdn_base' data source.

        Args:
           - co_id (int, optional): The company ID. Defaults to None.

        Returns:
           - DataFrame: The DataFrame containing the raw data.
        """
        # TODO add encoding latin1 for base only
        df = super().load_raw_data(co_id=co_id)
        # df = Utils.update_types_msisdn_base(df, MSISDN_base.dtypes)
        # df = df.select([self.msisdn, self.bill_cycle, self.status, self.date_event, self.acquisition_channel])
        df = Utils.date_format(df, new_dt_col=self.date, dt_col=self.date_event, format="dd/MM/yyyy HH:mm:ss")
        df = Utils.concise_status_names(df, status_col='status', new_status_col='status_new')
        return df

    def load_history_raw_data(self, list_extraction_dates=None):
        """
        Loads raw data from the 'msisdn_base' data source for historical data.

        Args:
           - list_extraction_dates (list, optional): List of extraction dates. Defaults to None.

        Returns:
           - DataFrame: The DataFrame containing the historical raw data.
        """
        # retrieve all extraction date of entity concerned
        if not list_extraction_dates:
            list_extraction_dates = self.get_extraction_dates()

        # get most recent extraction
        self.end_date = list_extraction_dates[-1]
        self.start_date = list_extraction_dates[0]
        df_history = self.load_raw_data()

        return df_history

    def save_parquet(self, df, stage):
        """
        Saves the DataFrame as a parquet file.

        Args:
           - df (DataFrame): The DataFrame to be saved.
           - stage (str): The stage where the parquet file will be saved.

        Returns:
           - None
        """
        return self.save_init(df, stage, date_column=self.date)
