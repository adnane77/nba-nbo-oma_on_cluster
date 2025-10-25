from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from pyspark.sql import functions as F
import datetime
class CellDictExtraction(DataSourceOma):
    name = 'cell_dict_extraction'
    delimiter = ';'
    cgi = 'cgi'
    struct_type = { 
                   'cgi': StringType(),
                'mcc': StringType(), 
                'mnc': StringType() ,
                'lac': StringType() , 
                'sac': StringType() , 
                'latitude': StringType() , 
                'longitude': StringType()}

    def get_table_schema(self,struct_type):
        """
        Retrieve the schema of the table as a StructType list of columns.

        Args:
            struct_type (dict): A dictionary representing the struct type information for the table.

        Returns:
            pyspark.sql.types.StructType: The schema of the table.
        """
        
        # Added to resolve co_id column not inside of any data source before this date
        if self.end_date > datetime.date(2023,1,22):
            struct_type = {key: value for key, value in struct_type.items() if key !=self.cgi}

        table_schema = StructType(
            [StructField(keys,values) for keys,values in struct_type.items()]
        )        
        return table_schema

    def load_raw_data(self):
        df = super().load_raw_data()
        if self.cgi not in df.columns:
            # print('add cgi')
            df = df.withColumn(self.cgi, F.concat_ws('', 'mcc', 'mnc', 'lac', 'sac'))
        return df
    
    def load_history_raw_data(self, list_extraction_dates=None):
        df = super().load_history_raw_data(list_extraction_dates)
        df = df.dropDuplicates()
        return df