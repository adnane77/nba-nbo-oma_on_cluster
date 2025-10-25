from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from pyspark.sql import functions as F
from common.utils import Utils
import datetime


class CellExtraction(DataSourceOma):
    name = 'cell_extraction'
    delimiter = ';'

    struct_type = {
        'co_id': StringType(),
        'msisdn': LongType(),
        'mcc': StringType(),
        'mnc': StringType(),
        'lac': StringType(),
        'sac': StringType(),
        'category': StringType(),
        'date_calc': StringType()}

    msisdn = "msisdn"
    co_id = "co_id"
    date = 'date'
    date_calc = "date_calc"
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    mcc = 'mcc'
    mnc = 'mnc'
    lac = 'lac'
    sac = 'sac'
    category = 'category'
    sum_nmsisdn = 'sum_nmsisdn'
    users_percentage = "users_percentage"
    # is_day_cell_change = 'is_day_cell_change'
    count_cgi_change = 'count_cgi_change'
    count_lac_change = 'count_lac_change'
    count_sac_change = 'count_sac_change'
    most_used_cell = 'most_used_cell'
    cgi = 'cgi'

    drop_columns = ['latitude', 'longitude']

    def __init__(self):
        super().__init__()
        cols_to_drop = [self.mcc, self.mnc, self.lac, self.sac, self.cgi, self.count_cgi_change, self.count_lac_change,
                        self.count_sac_change]
        self.drop_columns += cols_to_drop

    def get_table_schema(self, struct_type):
        """
        Retrieve the schema of the table as a StructType list of columns.

        Args:
            struct_type (dict): A dictionary representing the struct type information for the table.

        Returns:
            pyspark.sql.types.StructType: The schema of the table.
        """

        # Added to resolve co_id column inside of this data source before this date
        if self.end_date <= datetime.date(2023, 4, 20):
            struct_type = {
                #    'co_id': StringType(),
                'msisdn': LongType(),
                'mcc': StringType(),
                'mnc': StringType(),
                'lac': StringType(),
                'sac': StringType(),
                'category': StringType(),
                'date_calc': StringType()}
            # struct_type = {key: value for key, value in struct_type.items() if key !=self.cgi}

        table_schema = StructType(
            [StructField(keys, values) for keys, values in struct_type.items()]
        )
        return table_schema

    def load_raw_data(self, co_id=None):
        df = super().load_raw_data(co_id=co_id)
        # df.show(2)
        df = df.withColumnRenamed(self.date_calc, self.date)
        df = df.drop(self.category)
        df = self.correct_date_format(df)
        df = df.dropDuplicates()

        df.show()

        return df

    def load_parquet(self, stage=None, interval=None):
        # since missing values are fill at feat_eng stage and not preprocessing history has to be load here
        if not stage:
            stage = 'feature_extraction'
        return super().load_history(stage)
