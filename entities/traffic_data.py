from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from pyspark.sql import functions as F

class TrafficData(DataSourceOma):
    """
    Class representing the 'TrafficData' data source, inheriting from 'DataSourceOma'.

    Attributes:
        - name (str): The name of the data source.
        - delimiter (str): The delimiter used in the data.
        - struct_type (dict): Dictionary defining the schema of the data.
        - msisdn (str): Name of the 'msisdn' column in the DataFrame.
        - date (str): Name of the 'date' column in the DataFrame.
        - previous_date (str): Name of the 'previous_date' column in the DataFrame.
        - msisdn_bis (str): Name of the 'msisdn_bis' column in the DataFrame.
        - date_bis (str): Name of the 'date_bis' column in the DataFrame.
        - volume_traffic_data (str): Name of the 'VOLUME_TRAFFIC_DATA' column in the DataFrame.
        - volume_data (str): Name of the 'volume_data' column in the DataFrame.
        - activ_date (str): Name of the 'ACTIV_date' column in the DataFrame.
        - days_no_traffic_data (str): Name of the 'DAYS_NO_TRAFFIC_DATA' column in the DataFrame.
        - drop_columns (list): List of column names to be dropped from the DataFrame.

    Methods:
        - load_raw_data(self, co_id=None): Load the raw data from the traffic data source.
        - save_parquet(self, df, stage): Save the DataFrame into a parquet file.
    """
    name = 'traffic_data'
    delimiter = '|'
    struct_type = {
        'co_id': LongType(),       
        'msisdn': LongType(),
        'day': StringType(),
        'volume_data': DoubleType()
    }
    msisdn = "msisdn"
    date = "date"
    previous_date = 'day'
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    volume_traffic_data = "VOLUME_TRAFFIC_DATA"
    volume_data = 'volume_data'
    activ_date = "ACTIV_date"
    days_no_traffic_data = "DAYS_NO_TRAFFIC_DATA"
    
    drop_columns = ['volume_data', 'VOLUME_TRAFFIC_DATA', 'DAYS_NO_TRAFFIC_DATA']

    def __init__(self):
        """
        Constructor method initializing the 'TrafficData' class.
        """
        super().__init__()

    def load_raw_data(self, co_id=None):
        """
        Load the raw data from the traffic data source.

        Args:
            - co_id (int, optional): The co_id to filter the data. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the raw data from the traffic data source.
        """
        df = super().load_raw_data(co_id=co_id)
        df = df.na.fill(0)
        df = self.correct_date_format(df, self.previous_date)
        return df

    def save_parquet(self, df, stage):
        """
        Save the DataFrame into a parquet file.

        Args:
            - df (pyspark.sql.DataFrame): The DataFrame to be saved.
            - stage (str): The stage to save the DataFrame.
        """
        return super().save_parquet(df, stage)
