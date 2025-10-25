from data_preparation.data_source import DataSource, DataSourceOma
from entities.prediction import Prediction
from common.utils import Utils
from pyspark.sql.types import *


class CgTg(DataSourceOma):
    """
    Class representing the update of control group target group.

    Attributes:
        - msisdn (str): The 'msisdn' column name.
        - date (str): The 'date' column name.
        - status (str): The 'status' column name.
        - msisdn_old (str): The 'msisdn_old' column name.
        - msisdn_control (str): The 'msisdn_control' column name.
        - msisdn_target (str): The 'msisdn_target' column name.
        - group (str): The 'group' column name.
        - control (str): The control flag column name.
        - target (str): The target flag column name.
        - prop_TG (float): The proportion of target data.
        - name (str): The name of the data source.
        - saving_type (str): The saving type for the data source.

    """

    msisdn = 'msisdn'
    date = 'date'
    status = 'status'
    msisdn_old = 'msisdn_old'
    msisdn_control = 'msisdn_control'
    msisdn_target = 'msisdn_target'
    group = 'group'
    control = 'Control'
    target = 'Target'
    prop_TG = 0.9  #
    name = 'cg-tg'
    saving_type = 'parquet'

    def __init__(self):
        super().__init__()

    def load_cg_tg(self):
        """
        Loads data from the 'cg-tg' data source.

        Returns:
            - DataFrame: The DataFrame containing data from the 'cg-tg' data source.
        """
        stage = 'cg-tg'
        entity_path = self.get_path(stage, self.name)

        print(entity_path)
        df = Utils.spark.read.parquet(entity_path)
        return df

    def load_previous_stage(self, stage):
        """
        Load data from the previous stage.

        Args:
            df (_object_): _pyspark dataframe_
            stage (_string_): _pipeline stage_
        """
        print(stage)
        stage_dict = {
            'cg-tg': self.load_cg_tg(),
            # 'cg-tg': self.load_parquet(),
        }
        df = stage_dict[stage]
        return df

    def save_parquet(self, df, stage):
        """
        Save only new 'msisdn' to Control/Target split.

        Args:
            - df (object): The PySpark DataFrame.
            - stage (str): The pipeline stage.
        """
        # TODO to update no saving at end of concerned stage
        output_path = '{}/{}'.format(self.stage_save_dict[stage], self.name)
        if df:
            self.save_partition_by_date(df, output_path, saving_type=self.saving_type)
