from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from entities.adm import Adm
from entities.refill import Refill
from common.utils import Utils
from common.hardcoded import Environment


class Tac(Adm):
    """
    Class representing the 'Tac' data source, inheriting from 'Adm'.

    Attributes:
        - name (str): The name of the data source.
        - tac_dict_path (str): The path to the TAC dictionary.

    Methods:
        - load_raw_data(self): Load the raw data from the TAC dictionary.
        - load_history_raw_data(self, list_extraction_dates=None): Load the history of raw data from the TAC dictionary.
        - save_parquet(self, df=None, stage=None): Save the DataFrame into a parquet file (not implemented).
    """
    name = 'tac'
    # TODO to work with convention name this path should be updated in raw-data/tac folder -> no need to overwrite load_raw_date if it's the case
    # tac_dict_path = "gs://adm-features-test/admData1.parquet/"
    tac_dict_path = Environment.tac_dict_path

    def __init__(self):
        """
        Constructor method initializing the 'Tac' class.
        """
        super().__init__()

    def load_raw_data(self):
        """
        Load the raw data from the TAC dictionary.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the raw data.
        """
        df = Utils.spark.read.parquet(self.tac_dict_path)
        return df

    def load_history_raw_data(self, list_extraction_dates=None):
        """
        Load the history of raw data from the TAC dictionary.

        Args:
            - list_extraction_dates (list, optional): List of extraction dates. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the history of raw data.
        """
        return self.load_raw_data()

    def save_parquet(self, df=None, stage=None):
        """
        Save the DataFrame into a parquet file (not implemented).

        Args:
            - df (pyspark.sql.DataFrame, optional): The DataFrame to be saved. Defaults to None.
            - stage (str, optional): The stage to save the DataFrame. Defaults to None.
        """
        pass
