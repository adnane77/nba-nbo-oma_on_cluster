from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma

class VoiceIn(DataSourceOma):
    """
    Class representing Voice In traffic data.

    Attributes:
        - name (str): The name of the voice in traffic data entity.
        - delimiter (str): The delimiter used in the data.
        - struct_type (dict): The dictionary representing the data structure with attribute names and data types.
        - msisdn (str): The attribute name for the MSISDN (Mobile Subscriber Integrated Services Digital Network) number.
        - date (str): The attribute name for the date.
        - previous_date (str): The attribute name for the previous date.
        - msisdn_bis (str): The attribute name for the additional MSISDN number.
        - date_bis (str): The attribute name for the additional date.
        - count_traffic_voice_in (str): The attribute name for the count of voice in traffic.
        - dur_traffic_voice_in (str): The attribute name for the duration of voice in traffic.
        - days_no_traffic_voice_in (str): The attribute name for the number of days without voice in traffic.
        - activ_date (str): The attribute name for the activation date.
        - columns_count (list): A list of attribute names for traffic count columns.
        - columns_dur (list): A list of attribute names for traffic duration columns.

        - drop_columns (list): A list of columns to be dropped from the DataFrame.

    Methods:
        - __init__(self): Constructor method to initialize the VoiceIn instance.
        - load_raw_data(self, co_id=None): Method to load raw data from the source.
    
    Example:
        # Create a VoiceIn instance
        voice_in = VoiceIn()
    """

    name = 'traffic_voice_in'
    delimiter = '|'
    struct_type = {
        'co_id': LongType(),
        'TELEFONO_DESTINO': LongType(),
        'ID_DIA': StringType(),
        'NBRE_ORANGE_MOBILE': LongType(),
        'NBRE_ORANGE_FIXE': LongType(),
        'NBRE_IAM_MOBILE': LongType(),
        'NBRE_IAM_FIXE': LongType(),
        'NBRE_INWI_MOBILE': LongType(),
        'NBRE_INWI_FIXE': LongType(),
        'NBRE_INTER': LongType(),
        'SECONDES_ORANGE_MOBILE': LongType(),
        'SECONDES_ORANGE_FIXE': LongType(),
        'SECONDES_IAM_MOBILE': LongType(),
        'SECONDES_IAM_FIXE': LongType(),
        'SECONDES_INWI_MOBILE': LongType(),
        'SECONDES_INWI_FIXE': LongType(),
        'SECONDES_INTER': LongType()
    }

    msisdn = "msisdn"
    date = "date"
    previous_date = 'ID_DIA'
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    count_traffic_voice_in = "COUNT_TRAFFIC_VOICE_IN"
    dur_traffic_voice_in = "DUR_TRAFFIC_VOICE_IN"
    days_no_traffic_voice_in = 'DAYS_NO_TRAFFIC_VOICE_IN'
    activ_date = "ACTIV_date"
    columns_count = ['NBRE_ORANGE_MOBILE', 'NBRE_ORANGE_FIXE', 'NBRE_IAM_MOBILE', 'NBRE_IAM_FIXE',
                     'NBRE_INWI_MOBILE', 'NBRE_INWI_FIXE', 'NBRE_INTER']
    columns_dur = ['SECONDES_ORANGE_MOBILE', 'SECONDES_ORANGE_FIXE', 'SECONDES_IAM_MOBILE',
                   'SECONDES_IAM_FIXE', 'SECONDES_INWI_MOBILE', 'SECONDES_INWI_FIXE', 'SECONDES_INTER']

    drop_columns = ['NBRE_ORANGE_MOBILE', 'NBRE_ORANGE_FIXE', 'NBRE_IAM_MOBILE', 'NBRE_IAM_FIXE',
                    'NBRE_INWI_MOBILE', 'NBRE_INWI_FIXE', 'NBRE_INTER', 'SECONDES_ORANGE_MOBILE',
                    'SECONDES_ORANGE_FIXE', 'SECONDES_IAM_MOBILE', 'SECONDES_IAM_FIXE',
                    'SECONDES_INWI_MOBILE', 'SECONDES_INWI_FIXE', 'SECONDES_INTER',
                    'DAYS_NO_TRAFFIC_VOICE_IN_M-3', 'DAYS_NO_TRAFFIC_VOICE_IN_M-2',
                    'DAYS_NO_TRAFFIC_VOICE_IN_M-1',
                    'DAYS_NO_TRAFFIC_VOICE_IN', 'temp_start_streak', 'temp_streak_id', 'temp_streak_counter',
                    'temp_streak_counter_0']

    def __init__(self):
        """
        Constructor method to initialize the VoiceIn instance.
        """
        super().__init__()

    def load_raw_data(self, co_id=None):
        """
        Method to load raw data from the source.

        Args:
            - co_id (int, optional): The co_id value. Defaults to None.

        Returns:
            - DataFrame: The DataFrame containing the raw data.
        """
        df = super().load_raw_data(co_id=co_id)
        df = df.na.fill(0)
        df.printSchema()
        df = df.withColumnRenamed('TELEFONO_DESTINO', self.msisdn)
        df = self.correct_date_format(df, self.previous_date)
        return df
