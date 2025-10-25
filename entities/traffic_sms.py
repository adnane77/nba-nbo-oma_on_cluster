from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma

class TrafficSms(DataSourceOma):
    """
    Class representing the 'TrafficSms' data source, inheriting from 'DataSourceOma'.

    Attributes:
        - name (str): The name of the data source.
        - delimiter (str): The delimiter used in the data.
        - struct_type (dict): Dictionary defining the schema of the data.
        - msisdn (str): Name of the 'msisdn' column in the DataFrame.
        - date (str): Name of the 'date' column in the DataFrame.
        - previous_date (str): Name of the 'previous_date' column in the DataFrame.
        - msisdn_bis (str): Name of the 'msisdn_bis' column in the DataFrame.
        - date_bis (str): Name of the 'date_bis' column in the DataFrame.
        - nbr_out (str): Name of the 'NBR_OUT' column in the DataFrame.
        - nbr_in (str): Name of the 'NBR_IN' column in the DataFrame.
        - count_traffic_sms_out (str): Name of the 'COUNT_TRAFFIC_SMS_OUT' column in the DataFrame.
        - count_traffic_sms_in (str): Name of the 'COUNT_TRAFFIC_SMS_IN' column in the DataFrame.
        - days_no_traffic_sms_out (str): Name of the 'DAYS_NO_TRAFFIC_SMS_OUT' column in the DataFrame.
        - days_no_traffic_sms_in (str): Name of the 'DAYS_NO_TRAFFIC_SMS_IN' column in the DataFrame.
        - activ_date (str): Name of the 'ACTIV_date' column in the DataFrame.
        - count_traffic_sms (str): Name of the 'COUNT_TRAFFIC_SMS' column in the DataFrame.
        - days_no_traffic_sms (str): Name of the 'DAYS_NO_TRAFFIC_SMS' column in the DataFrame.
        - drop_columns (list): List of column names to be dropped from the DataFrame.

    Methods:
        - load_raw_data(self, co_id=None): Load the raw data from the traffic SMS data source.
    """
    name = 'traffic_sms'
    delimiter = '|'
    struct_type = {
        'co_id': LongType(),       
        'msisdn': LongType(),
        'ID_DIA': StringType(),
        'NBR_OUT': LongType(),
        'NBR_IN': LongType()
    }
    msisdn = "msisdn"
    date = "date"
    previous_date = 'ID_DIA'
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    nbr_out = 'NBR_OUT'
    nbr_in = "NBR_in"
    count_traffic_sms_out = "COUNT_TRAFFIC_SMS_OUT"
    count_traffic_sms_in = "COUNT_TRAFFIC_SMS_IN"
    days_no_traffic_sms_out = "DAYS_NO_TRAFFIC_SMS_OUT"
    days_no_traffic_sms_in = "DAYS_NO_TRAFFIC_SMS_IN"
    activ_date = "ACTIV_date"
    count_traffic_sms = 'COUNT_TRAFFIC_SMS'
    days_no_traffic_sms = 'DAYS_NO_TRAFFIC_SMS'

    drop_columns = ['NBR_OUT', 'NBR_IN', 'COUNT_TRAFFIC_SMS_OUT', 'COUNT_TRAFFIC_SMS_IN', 'COUNT_TRAFFIC_SMS',
                    'DAYS_NO_TRAFFIC_SMS', 'DAYS_NO_TRAFFIC_SMS_OUT']

    def __init__(self):
        """
        Constructor method initializing the 'TrafficSms' class.
        """
        super().__init__()

    def load_raw_data(self, co_id=None):
        """
        Load the raw data from the traffic SMS data source.

        Args:
            - co_id (int, optional): The co_id to filter the data. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the raw data from the traffic SMS data source.
        """
        df = super().load_raw_data(co_id=co_id)
        df = df.na.fill(0)
        df = self.correct_date_format(df, self.previous_date)
        return df
