from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from entities.refill import Refill
from pyspark.sql import functions as F

class Adm(DataSourceOma):
    """
    Class representing the 'adm' data source.

    Attributes:
        - name (str): The name of the data source.
        - delimiter (str): The delimiter used in the data source.
        - struct_type (dict): Dictionary containing column names and their corresponding data types.
        - msisdn (str): The 'msisdn' column name.
        - date (str): The 'date' column name.
        - msisdn_bis (str): The 'msisdn_bis' column name.
        - date_bis (str): The 'date_bis' column name.
        - tac (str): The 'TAC' column name.
        - tac_old (str): The 'TAC_old' column name.
        - tac_new (str): The 'TAC_new' column name.
        - month (str): The 'month' column name.
        - camera_resolution (str): The 'CAMERA_RESOLUTION' column name.
        - nb_cpu_for_mm (str): The 'PROCESSOR_CORES' column name.
        - screen_size_pixels (str): The 'SCREEN_RESOLUTION' column name.
        - lte_frequencies_supported (str): The 'LTE_FREQUENCIES_SUPPORTED' column name.
        - user_int_memory (str): The 'USER_INT_MEMORY' column name.
        - comparable_features (list): List of comparable features.
        - cols_to_select (list): List of columns to be selected.
        - ranking_dict (dict): Dictionary containing ranking information for specific features.
        - bool_map (dict): Dictionary mapping 'Yes'/'No' values to 'T'/'F'.
        - adm_dates (list): List of 'adm' dates.
    """

    name = 'adm'
    delimiter = ';'
    struct_type = {
        'co_id': LongType(),
        'msisdn': LongType(),
        'TAC': StringType()
    }
    msisdn = "msisdn"
    date = "date"
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    tac = 'TAC'
    tac_old = 'TAC_old'
    tac_new = "TAC_new"
    month = "month"
    camera_resolution = 'CAMERA_RESOLUTION'
    nb_cpu_for_mm = 'PROCESSOR_CORES'
    screen_size_pixels = 'SCREEN_RESOLUTION'
    lte_frequencies_supported = 'LTE_FREQUENCIES_SUPPORTED'
    user_int_memory = 'USER_INT_MEMORY'
    comparable_features = [
        'WIFI_CAPABLE', 'PROCESSOR_CORES', 'DUAL_SIM', 'LTE_FREQUENCIES_SUPPORTED',
        'HIGHEST_CAPABILITY', 'GPS', 'CAMERA', 'CAMERA_RESOLUTION',
        'SCREEN_RESOLUTION', 'USER_INT_MEMORY'
    ]
    cols_to_select = ['TAC'] + comparable_features

    ranking_dict = {
        'WIFI_CAPABLE': {'T': '1', 'F': '0', 'N/A': '0'},
        'GPS': {'T': '1', 'F': '0', 'N/A': '0'},
        'HIGHEST_CAPABILITY': {'1G': '1', '2G': '2', '3G': '3', '4G': '4', '5G': '5', 'N/A': '0'},
        'CAMERA': {'T': '1', 'F': '0', 'N/A': '0'},
        'LTE_FREQUENCIES_SUPPORTED': {'T': '1', 'F': '0', 'N/A': '0'},
        'DUAL_SIM': {'N/A': '0', 'T': '1', 'F': '0'}
    }

    bool_map = {'Yes': 'T', 'No': 'F', 'N': 'F', 'Y': 'T', 'YES': 'T', 'NO': 'F'}

    adm_dates = ['2022-10-02', '2022-10-22', '2022-11-22', '2022-10-22']

    def __init__(self):
        """
        Initialize the 'Adm' class instance.
        """
        super().__init__()

    def load_raw_data(self, co_id=None):
        """
        Loads raw data from the 'adm' data source.

        Args:
            - co_id (int, optional): The company ID. Defaults to None.

        Returns:
            - DataFrame: The DataFrame containing the raw data.
        """
        df = super().load_raw_data(co_id=co_id)
        df = df.withColumn(self.date, F.lit(self.end_date))

        return df

    def get_start_date(self):
        """
        Gets the start date from the 'Refill' class.

        Returns:
            - str: The start date.
        """
        self.start_date = Refill().get_start_date()

        return self.start_date
