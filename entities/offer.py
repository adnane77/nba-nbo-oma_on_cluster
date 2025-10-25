from common.hardcoded import Environment
from data_preparation.data_source import DataSourceOma
from common.utils import Utils
from entities.model import Model
import datetime
import pyspark.sql.functions as F


# TODO rename entity
class Offer(DataSourceOma):
    """
    Class use to manipulate training set correspond at the correct offer.

    Attributes:
        - date (str): The 'date' column name.
        - max_pred_churn_dict (dict): Dictionary containing the maximum predicted churn values for different offer types.
        - drop_columns (list): List of columns to be dropped.
        - type_offer (str): Type of the offer ('regular' by default).
        - creation_date (datetime.date): Date of offer creation.
        - name (str): Name of the offer training set.

    Methods:
        - __init__(self, type_offer='regular', creation_date=datetime.date.today(), step=False): Constructor method initializing the 'Offer' class.
        - load_parquet(self): Loads parquet data from the 'merge_features' stage.
        - load_by_duration(self, duration, end_date=Environment.extraction_end_date): Loads data by a specified duration.
        - save_parquet(self, df, stage=None, saving_mode='append'): Saves the DataFrame as a parquet file.
        - load_by_month(self, date_load): Loads data by month.
        - load_history(self, year=None): Loads historical data for the offer.

    """
    date = 'date'
    max_pred_churn_dict = {
        1: 26000,
        18: 4000
    }
    drop_columns = ['streak_counter']
    # TODO to put in harcoded ??? since model index has to be change in case there is a retraining 
    offer_dict = {
        'regular': {
            'model_entity': Model(model_index=Environment.index_regular
                                  #  '2_2'
                                  # '2_2_test'
                                  ),
            'ohe': True
        },
        'all': {
            'model_entity': Model(model_index=Environment.index_all
                                  #  '2_2_all'
                                  # '2_2_all_test'
                                  ),
            'ohe': None
        },
        'yoxo': {
            'model_entity': Model(model_index=Environment.index_yoxo
                                  #  '2_2_yoxo'
                                  # '2_2_yoxo_test'
                                  ),
            'ohe': None
        }
    }

    # TODO uodate regular to use filter scope
    def __init__(self, type_offer='regular', creation_date=datetime.date.today(), step=False):
        """
        Constructor method initializing the 'Offer' class.

        Args:
            - type_offer (str, optional): Type of the offer. Defaults to 'regular'.
            - creation_date (datetime.date, optional): Date of offer creation. Defaults to the current date.
            - step (bool, optional): If True, adds '_step' to the name of the offer training set. Defaults to False.
        """
        super().__init__()
        self.type_offer = type_offer
        self.creation_date = creation_date
        self.name = '{}_training_set_{}'.format(self.type_offer, str(creation_date))
        if step:
            self.name += '_step'

    def load_parquet(self):
        """
        Loads parquet data from the 'merge_features' stage.

        Returns:
            - DataFrame: The DataFrame containing the loaded data.
        """
        stage = 'merge_features'
        paths = self.get_path(stage)
        df = Utils.spark.read.parquet(*paths)
        return df

    # TODO remove should be use only to load traininset or save them not loading merge feature store use feature_sotre entity for this
    def load_by_duration(self, duration, end_date=Environment.extraction_end_date):
        """
        Loads data by a specified duration.

        Args:
            - duration (int): The duration for which data will be loaded.
            - end_date (datetime.date, optional): End date for the data loading. Defaults to Environment.extraction_end_date.

        Returns:
            - DataFrame: The DataFrame containing the loaded data.
        """
        # TODO removes harcoded path only for testing
        # entity_path = 'gs://nba-nbo-use-cases-prod/campaign-1/feature_eng/{}/final'.format(self.name)
        stage = 'merge_features'
        entity_path = self.get_path(stage)
        interval_paths = self.get_range_path(entity_path, end_date=end_date, duration=duration)
        df = Utils.spark.read.parquet(*interval_paths)
        return df

    def save_parquet(self, df, stage=None, saving_mode='append'):
        """
        Saves the DataFrame as a parquet file.

        Args:
            - df (DataFrame): The DataFrame to be saved.
            - stage (str, optional): The stage where the parquet file will be saved. Defaults to 'training'.
            - saving_mode (str, optional): The saving mode for the DataFrame. Defaults to 'append'.

        Returns:
            None
        """
        stage = 'training'
        # super().save_parquet(df,stage,saving_mode) 
        self.save_init(df=df, stage=stage, date_column=self.date, saving_mode=saving_mode)

    # def save_training_sets(self,entity_dict)

    def load_by_month(self, date_load):
        """
        Loads data by month.

        Args:
            - date_load (datetime.date): The date for which data will be loaded.

        Returns:
            - DataFrame: The DataFrame containing the loaded data.
        """
        entity_path = '{}/{}'.format(Environment.training_path, self.name)
        return super().load_by_month(date_load, entity_path=entity_path)

    def load_history(self, year=None):
        """
        Loads historical data for the offer.

        Args:
            - year (int, optional): The year for which historical data will be loaded. Defaults to None.

        Returns:
            - DataFrame: The DataFrame containing the historical data.
        """
        entity_path = '{}/{}'.format(Environment.training_path, self.name)
        print("training path : {}".format(entity_path))
        if year:
            entity_path += '/year={}'.format(year)
        return super().load_history(entity_path=entity_path)
