from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from pyspark.sql import functions as F
import datetime
class ExportGB(DataSourceOma):
    name = 'export_gb'
    delimiter = ';'
    
    struct_type = { 
        'startdate' : DateType(),
        'imsi': StringType(),
        'msisdn': LongType(),
        'k9': FloatType(),
        'k12': FloatType(),}

    msisdn      = "msisdn"
    co_id = "co_id"
    date = 'date'
    startdate        = "startdate"
    msisdn_bis  = "msisdn_bis"
    date_bis    = "date_bis"
    
    #KPIs
    k9 = 'k9'
    k12 = 'k12'
   
    attach_success_rate = "attach_success_rate"
    PDP_context_activation_number =  "PDP_context_activation_number"

    drop_columns = ['imsi']

    def __init__(self):
        super().__init__()
        # self.start_date =self.end_date - datetime.timedelta(days=30)
        cols_to_drop = [self.k9,self.k12]
        self.drop_columns += cols_to_drop

    def load_raw_data(self):
        df = super().load_raw_data()
        df = df.withColumnRenamed(self.startdate,self.date)

        return df