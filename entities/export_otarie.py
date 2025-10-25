from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from pyspark.sql import functions as F
import datetime
class ExportOtarie(DataSourceOma):
    name = 'export_otarie'
    delimiter = ';'
    
    struct_type = { 
        'startdate' : DateType(),
        'imsi': StringType(),
        'msisdn': LongType(),
        'k13': FloatType(),
        'k14_2g': FloatType(),
        'k14_3g': FloatType(),
        'k14_4g': FloatType(),
        'k15_2g': FloatType(),
        'k15_3g': FloatType(),
        'k15_4g': FloatType(),
        'k16_2g': FloatType(),
        'k16_3g': FloatType(),
        'k16_4g': FloatType(),
        'k17_2g': FloatType(),
        'k17_3g': FloatType(),
        'k17_4g': FloatType(),
        'k18_2g': FloatType(),
        'k18_3g': FloatType(),
        'k18_4g': FloatType(),
        'k19_2g': FloatType(),
        'k19_3g': FloatType(),
        'k19_4g': FloatType(),
        'k20_2g': FloatType(),
        'k20_3g': FloatType(),
        'k20_4g': FloatType(),}

    msisdn      = "msisdn"
    co_id = "co_id"
    date = 'date'
    startdate        = "startdate"
    msisdn_bis  = "msisdn_bis"
    date_bis    = "date_bis"
   
#    KPIs

    k13 = 'k13' 
    k14_2g = 'k14_2g'
    k14_3g = 'k14_3g'
    k14_4g = 'k14_4g'
    k15_2g = 'k15_2g'
    k15_3g = 'k15_3g'
    k15_4g = 'k15_4g' 
    k16_2g = 'k16_2g'
    k16_3g = 'k16_3g'
    k16_4g = 'k16_4g'
    k17_2g = 'k17_2g'
    k17_3g = 'k17_3g'
    k17_4g = 'k17_4g'
    k18_2g = 'k18_2g'
    k18_3g = 'k18_3g'
    k18_4g = 'k18_4g'
    k19_2g = 'k19_2g'
    k19_3g = 'k19_3g'
    k19_4g  = 'k19_4g'
    k20_2g = 'k20_2g'
    k20_3g = 'k20_3g'
    k20_4g = 'k20_4g'

    drop_columns = ['imsi']

    def __init__(self):
        super().__init__()
        # self.start_date =self.end_date - datetime.timedelta(days=30)
        cols_to_drop = [self.k13,self.k14_2g ,self.k14_3g  ,self.k14_4g , self.k15_2g ,self.k15_3g  ,self.k15_4g , self.k16_2g ,self.k16_3g  ,self.k16_4g ,
                self.k17_2g ,self.k17_3g  ,self.k17_4g , self.k18_2g ,self.k18_3g  ,self.k18_4g , self.k19_2g ,self.k19_3g  ,self.k19_4g , self.k20_2g ,self.k20_3g  ,self.k20_4g  ]
        self.drop_columns += cols_to_drop
    
    def load_raw_data(self):
        df = super().load_raw_data()
        df = df.withColumnRenamed(self.startdate,self.date)

        return df