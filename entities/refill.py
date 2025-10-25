from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from pyspark.sql import functions as F


class Refill(DataSourceOma):
    """
    Class representing the 'Refill' data source.

    Attributes:
        - name (str): The name of the data source.
        - delimiter (str): The delimiter used in the data source.
        - struct_type (dict): Dictionary containing column names and their corresponding data types.
        - msisdn (str): The 'msisdn' column name.
        - date (str): The 'date' column name.
        - msisdn_bis (str): The 'msisdn_bis' column name.
        - date_bis (str): The 'date_bis' column name.
        - refill_date (str): The 'refill_date' column name.
        - refill_amount (str): The 'refill_amount' column name.
        - volume_refill (str): The 'VOLUME_REFILL' column name.
        - count_refill (str): The 'COUNT_REFILL' column name.
        - drop_columns (list): List of columns to be dropped.

    Methods:
        - __init__(self): Constructor method initializing the 'Refill' class.
        - load_raw_data(self, co_id=None): Loads raw data from the 'Refill' data source.

    """
    name = 'refill'
    delimiter = '|'
    struct_type = {'co_id': LongType(),
                   'msisdn': LongType(),
                   'refill_date': StringType(),
                   'channel2': StringType(),
                   'refill_type': StringType(),
                   'segment1': StringType(),
                   'segment2': StringType(),
                   'rate_plan': StringType(),
                   'refill_amount': LongType()}

    msisdn = "msisdn"
    date = "date"
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    refill_date = "refill_date"
    refill_amount = "refill_amount"
    volume_refill = 'VOLUME_REFILL'
    count_refill = "COUNT_REFILL"
    cols_to_drop_preproc = ['channel2', 'refill_type', 'segment1', 'segment2', 'rate_plan']

    drop_columns = ['refill_amount', 'COUNT_REFILL', 'VOLUME_REFILL']

    def __init__(self):
        """
        Constructor method initializing the 'Refill' class.
        """
        super().__init__()

    def load_raw_data(self, co_id=None):
        """
        Loads raw data from the 'Refill' data source.

        Args:
            - co_id (int, optional): The company ID. Defaults to None.

        Returns:
            - DataFrame: The DataFrame containing the raw data.
        """
        df = super().load_raw_data(co_id=co_id)
        df = df.withColumnRenamed(self.refill_date, self.date)
        # df = df.withColumn(self.date, F.to_date(F.col(self.date),'dd-MM-yyyy'))
        df = self.correct_date_format(df)
        return df
