from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma


class ScComplement(DataSourceOma):
    """
    Class representing the 'ScComplement' data source.

    Attributes:
        - name (str): The name of the data source.
        - delimiter (str): The delimiter used in the data source.
        - struct_type (dict): Dictionary containing column names and their corresponding data types.
        - msisdn (str): The 'msisdn' column name.
        - date (str): The 'date' column name.
        - msisdn_bis (str): The 'msisdn_bis' column name.
        - date_bis (str): The 'date_bis' column name.

    Methods:
        - load_history_raw_data(self, list_extraction_dates=None): Loads raw data from the 'ScComplement' data source for historical data.

    """
    name = 'sc_complement'
    delimiter = '|'
    struct_type = {'co_id': LongType(),
                   'msisdn': LongType(),
                   'code_plan': LongType(),
                   'plan_tarifaire': StringType(),
                   'mode_paiement': StringType()}
    msisdn = "msisdn"
    date = "date"
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"

    def __init__(self):
        """
        Constructor method initializing the 'ScComplement' class.
        """
        super().__init__()

    def load_history_raw_data(self, list_extraction_dates=None):
        """_summary_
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
