from data_preparation.data_source import DataSourceOma


class VoiceInOut(DataSourceOma):
    """
    Class representing Voice In/Out traffic data.

    Attributes:
        - name (str): The name of the voice in/out traffic data entity.
        - msisdn (str): The attribute name for the MSISDN (Mobile Subscriber Integrated Services Digital Network) number.
        - date (str): The attribute name for the date.
        - msisdn_in (str): The attribute name for the incoming MSISDN number.
        - date_in (str): The attribute name for the incoming date.
        - year (str): The attribute name for the year.
        - day (str): The attribute name for the day.
        - month (str): The attribute name for the month.
        - year_in (str): The attribute name for the incoming year.
        - day_in (str): The attribute name for the incoming day.
        - month_in (str): The attribute name for the incoming month.
        - activ_date (str): The attribute name for the activation date.
        - count_traffic_voice (str): The attribute name for the count of voice traffic.
        - dur_traffic_voice (str): The attribute name for the duration of voice traffic.
        - days_no_traffic_voice (str): The attribute name for the number of days without voice traffic.

        - drop_columns (list): A list of columns to be dropped from the DataFrame.

    Methods:
        - __init__(self): Constructor method to initialize the VoiceInOut instance.
        load_previous_stage(self, stage): Method to load data from the previous stage.

    Example:
        # Create a VoiceInOut instance
        voice_in_out = VoiceInOut()
    """

    name = 'traffic_voice_in_out'
    msisdn = "msisdn"
    date = "date"
    msisdn_in = "msisdn_in"
    date_in = "date_in"
    year = "year"
    day = "day"
    month = "month"
    year_in = "year_in"
    day_in = "day_in"
    month_in = "month_in"
    activ_date = "ACTIV_date"
    count_traffic_voice = 'COUNT_TRAFFIC_VOICE'
    dur_traffic_voice = 'DUR_TRAFFIC_VOICE'
    days_no_traffic_voice = "DAYS_NO_TRAFFIC_VOICE"

    drop_columns = ['COUNT_TRAFFIC_VOICE_OUT', 'COUNT_TRAFFIC_VOICE_OUT_M-3',
                    'COUNT_TRAFFIC_VOICE_OUT_M-2', 'COUNT_TRAFFIC_VOICE_OUT_M-1',
                    'DUR_TRAFFIC_VOICE_OUT', 'DUR_TRAFFIC_VOICE_OUT_M-3',
                    'DUR_TRAFFIC_VOICE_OUT_M-2', 'DUR_TRAFFIC_VOICE_OUT_M-1',
                    'COUNT_TRAFFIC_VOICE_IN', 'COUNT_TRAFFIC_VOICE_IN_M-3',
                    'COUNT_TRAFFIC_VOICE_IN_M-2', 'COUNT_TRAFFIC_VOICE_IN_M-1',
                    'DUR_TRAFFIC_VOICE_IN', 'DUR_TRAFFIC_VOICE_IN_M-3',
                    'DUR_TRAFFIC_VOICE_IN_M-2', 'DUR_TRAFFIC_VOICE_IN_M-1',
                    'COUNT_TRAFFIC_VOICE', 'DUR_TRAFFIC_VOICE'
                    ]

    def __init__(self):
        """
        Constructor method to initialize the VoiceInOut instance.
        """
        super().__init__()

    def load_previous_stage(self, stage):
        """
        Method to load data from the previous stage.

        Args:
            - stage (str): The name of the previous stage.

        Returns:
            - DataFrame: The DataFrame containing the data from the previous stage.
        """
        stage_dict = {
            # 'preprocessing': self.load_raw_data(),
            'feature_extraction': self.load_parquet(),
        }
        df = stage_dict[stage]
        return df
