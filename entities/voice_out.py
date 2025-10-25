from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma

class VoiceOut(DataSourceOma):
    """
    Class representing Voice Out traffic data.

    Attributes:
        - name (str): The name of the voice out traffic data entity.
        - delimiter (str): The delimiter used in the data.
        - struct_type (dict): The dictionary representing the data structure with attribute names and data types.
        - msisdn (str): The attribute name for the MSISDN (Mobile Subscriber Integrated Services Digital Network) number.
        - date (str): The attribute name for the date.
        - msisdn_bis (str): The attribute name for the additional MSISDN number.
        - date_bis (str): The attribute name for the additional date.
        - columns_count (list): A list of attribute names for traffic count columns.
        - columns_dur (list): A list of attribute names for traffic duration columns.
        - count_traffic_voice_out (str): The attribute name for the count of voice out traffic.
        - dur_traffic_voice_out (str): The attribute name for the duration of voice out traffic.
        - days_no_traffic_voice_out (str): The attribute name for the number of days without voice out traffic.
        - activ_date (str): The attribute name for the activation date.

        - drop_columns (list): A list of columns to be dropped from the DataFrame.

    Methods:
        - __init__(self): Constructor method to initialize the VoiceOut instance.
        - load_raw_data(self, co_id=None): Method to load raw data from the source.
    
    Example:
        # Create a VoiceOut instance
        voice_out = VoiceOut()
    """

    name = 'traffic_voice_out'
    delimiter = '|'
    struct_type = {
        'co_id': LongType(),
        'msisdn': LongType(),
        'date': StringType(),
        'count_call_out_orange_mobile': LongType(),
        'count_call_out_orange_fixe': LongType(),
        'count_call_out_iam_mobile': LongType(),
        'count_call_out_iam_fixe': LongType(),
        'COUNT_CALL_OUT_INWI_MOBILE': LongType(),
        'COUNT_CALL_OUT_INWI_FIXE': LongType(),
        'COUNT_CALL_OUT_INTERNATIONAL': LongType(),
        'COUNT_CALL_OUT_AUTRE': LongType(),
        'DUR_CALL_OUT_ORANGE_MOBILE': LongType(),
        'DUR_CALL_OUT_ORANGE_FIXE': LongType(),
        'DUR_CALL_OUT_IAM_MOBILE': LongType(),
        'DUR_CALL_OUT_IAM_FIXE': LongType(),
        'DUR_CALL_OUT_INWI_MOBILE': LongType(),
        'DUR_CALL_OUT_INWI_FIXE': LongType(),
        'DUR_CALL_OUT_INTERNATIONAL': LongType(),
        'DUR_CALL_OUT_AUTRE': LongType()
    }

    msisdn = "msisdn"
    date = "date"
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    columns_count = ['count_call_out_orange_mobile', 'count_call_out_orange_fixe', 'count_call_out_iam_mobile',
                     'count_call_out_iam_fixe', 'COUNT_CALL_OUT_INWI_MOBILE', 'COUNT_CALL_OUT_INWI_FIXE',
                     'COUNT_CALL_OUT_INTERNATIONAL', 'COUNT_CALL_OUT_AUTRE']
    columns_dur = ['DUR_CALL_OUT_ORANGE_MOBILE', 'DUR_CALL_OUT_ORANGE_FIXE', 'DUR_CALL_OUT_IAM_MOBILE',
                   'DUR_CALL_OUT_IAM_FIXE', 'DUR_CALL_OUT_INWI_MOBILE', 'DUR_CALL_OUT_INWI_FIXE',
                   'DUR_CALL_OUT_INTERNATIONAL', 'DUR_CALL_OUT_AUTRE']

    count_traffic_voice_out = "COUNT_TRAFFIC_VOICE_OUT"
    dur_traffic_voice_out = "DUR_TRAFFIC_VOICE_OUT"
    days_no_traffic_voice_out = 'DAYS_NO_TRAFFIC_VOICE_OUT'
    activ_date = "ACTIV_date"

    drop_columns = ['count_call_out_orange_mobile', 'count_call_out_orange_fixe',
                    'count_call_out_iam_mobile',
                    'count_call_out_iam_fixe', 'COUNT_CALL_OUT_INWI_MOBILE',
                    'COUNT_CALL_OUT_INWI_FIXE', 'COUNT_CALL_OUT_INTERNATIONAL',
                    'COUNT_CALL_OUT_AUTRE', 'DUR_CALL_OUT_ORANGE_MOBILE',
                    'DUR_CALL_OUT_ORANGE_FIXE', 'DUR_CALL_OUT_IAM_MOBILE',
                    'DUR_CALL_OUT_IAM_FIXE', 'DUR_CALL_OUT_INWI_MOBILE',
                    'DUR_CALL_OUT_INWI_FIXE', 'DUR_CALL_OUT_INTERNATIONAL',
                    'DUR_CALL_OUT_AUTRE', 'DAYS_NO_TRAFFIC_VOICE_OUT_M-3', 'DAYS_NO_TRAFFIC_VOICE_OUT_M-2',
                    'DAYS_NO_TRAFFIC_VOICE_OUT_M-1',
                    'DAYS_NO_TRAFFIC_VOICE_OUT', 'temp_start_streak', 'temp_streak_id', 'temp_streak_counter',
                    'temp_streak_counter_0']

    def __init__(self):
        """
        Constructor method to initialize the VoiceOut instance.
        """
        super().__init__()

    def load_raw_data(self, co_id=None):
        """
        Method to load raw data from the source.

        Args:
            co_id (int, optional): The co_id value. Defaults to None.

        Returns:
            DataFrame: The DataFrame containing the raw data.
        """
        df = super().load_raw_data(co_id=co_id)
        df = df.na.fill(0)
        df = self.correct_date_format(df)
        return df
