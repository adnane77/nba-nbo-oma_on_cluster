from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from pyspark.sql import functions as F
from common.utils import Utils

class HistoryChangeMsisdn(DataSourceOma):
    """
    Class representing the 'history_change_msisdn' data source.

    Attributes:
        - name (str): The name of the data source.
        - delimiter (str): The delimiter used in the data source.
        - struct_type (dict): Dictionary containing column names and their corresponding data types.
        - old_msisdn (str): The 'old_msisdn' column name.
        - new_msisdn (str): The 'new_msisdn' column name.
        - msisdn (str): The 'msisdn' column name.
        - date (str): The 'date' column name.
        - flag_resil (str): The 'flag_resil' column name.
        - msisdn_bis (str): The 'msisdn_bis' column name.
        - date_bis (str): The 'date_bis' column name.
        - changement_date (str): The 'changement_date' column name.
        - resil_date (str): The 'resil_date' column name.
        - drop_columns (list): List of columns to be dropped from the DataFrame.
    """

    name = 'history_change_msisdn'
    delimiter = ';'
    struct_type = {
        'old_msisdn': LongType(),
        'new_msisdn': LongType(),
        'changement_date': StringType(),
        'msisdn': LongType(),
        'co_id': LongType(),       
        'flag_resil': LongType(),
        'resil_date': StringType()
    }

    old_msisdn = 'old_msisdn'
    new_msisdn = 'new_msisdn'
    msisdn = "msisdn"
    date = 'date'
    flag_resil = 'flag_resil'
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    changement_date = "changement_date"
    resil_date = "resil_date"

    drop_columns = []

    def load_raw_data(self, co_id=None):
        """
        Loads raw data from the 'history_change_msisdn' data source.

        Args:
            - co_id (int, optional): The company ID. Defaults to None.

        Returns:
            - DataFrame: The DataFrame containing the raw data.
        """
        df = super().load_raw_data(co_id=co_id)
        df = Utils.date_format(df, new_dt_col=self.date, dt_col=self.changement_date, format="dd/MM/yyyy HH:mm:ss")
        return df
