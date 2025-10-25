from data_preparation.data_source import DataSourceOma
from common.utils import Utils
from pyspark.sql import functions as F
import datetime
from common.hardcoded import Environment
class FeatureStore(DataSourceOma):
    """
    Class representing the 'FeatureStore' data source.

    Attributes:
        - date (str): The 'date' column name.
        - msisdn (str): The 'msisdn' column name.
        - label (str): The 'LABEL_SUSP_S03' column name.
    """
    date = 'date'
    msisdn = 'msisdn'
    label = 'LABEL_SUSP_S03'
    
    def __init__(self):
        super().__init__()
        self.start_date =self.end_date - datetime.timedelta(days=Environment.historical_depth)

    def load_parquet(self):
        """
        Loads data from the 'merge_features' stage as a Parquet file.

        Returns:
            - DataFrame: The DataFrame containing the data from the 'merge_features' stage.
        """
        stage = 'merge_features'
        paths = self.get_path(stage)
        paths += '/'
        df = Utils.spark.read.parquet(paths)
        return df

    # TODO to update use for testing
    def load_previous_stage(self, stage):
        """
        Loads data from the previous stage as a Parquet file.
        Args:
            - stage (str): The name of the previous stage.

        Returns:
            - function: A function reference to load_parquet method for now.
        """
        return self.load_parquet()
    
    def load_history(self, stage=None, entity_path=None, year=None):
        return self.load_parquet()
    
    def load_by_duration(self,duration,end_date=Environment.extraction_end_date):
        # TODO removes harcoded path only for testing
        # entity_path = 'gs://nba-nbo-use-cases-prod/campaign-1/feature_eng/{}/final'.format(self.name)
        stage = 'merge_features'
        entity_path = self.get_path(stage)    
        interval_paths = self.get_range_path(entity_path,end_date=end_date,duration=duration)
        df = Utils.spark.read.parquet(*interval_paths)      
        return df 
    def save_init(self,df,stage,saving_mode='overwrite'):
        # print(self.stage_save_dict[stage])
        output_path = '{}/'.format(self.stage_save_dict[stage])
        # print(output_path)
        self.save_partition_by_date(df,output_path,'parquet',date_column=self.date,saving_mode=saving_mode)
    
    def save_parquet(self,df,stage,saving_mode='append'):
        print(self.start_date)
        df = df.filter(F.col(self.date)>self.start_date)
        df = df.dropDuplicates(subset=[self.msisdn,self.date])
        # print(self.stage_save_dict[stage])
        # compute dataframe size

        from pyspark.util import SizeEstimator

        # Get approximate size in bytes
        size_bytes = SizeEstimator.estimate(df)
        size_gb = size_bytes.toDouble  / (1024 * 1024 * 1024)
        print(f"Approximate size: {size_gb:.2f} GB")
        
        output_path = '{}/'.format(self.stage_save_dict[stage])
        # print(output_path)
        self.save_partition_by_date(df,output_path,'parquet',date_column=self.date,saving_mode=saving_mode)

        
        return self.load_parquet

    def save_init(self, df, stage, saving_mode='overwrite'):
        """
        Saves the initial data into the FeatureStore.

        Args:
            - df (DataFrame): The DataFrame containing the data to be saved.
            - stage (str): The name of the stage.
            - saving_mode (str, optional): The saving mode. Defaults to 'overwrite'.
        """
        output_path = '{}/'.format(self.stage_save_dict[stage])
        self.save_partition_by_date(df, output_path, 'parquet', date_column=self.date, saving_mode=saving_mode)

    def save_parquet(self, df, stage, saving_mode='append'):
        """
        Saves data into the FeatureStore as a Parquet file.

        Args:
            - df (DataFrame): The DataFrame containing the data to be saved.
            - stage (str): The name of the stage.
            - saving_mode (str, optional): The saving mode. Defaults to 'append'.
        """
        df = df.filter(F.col(self.date) > self.start_date)
        df = df.dropDuplicates(subset=[self.msisdn, self.date])
        output_path = '{}/'.format(self.stage_save_dict[stage])
        self.save_partition_by_date(df, output_path, 'parquet', date_column=self.date, saving_mode=saving_mode)
