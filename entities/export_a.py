from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from pyspark.sql import functions as F
import datetime
class ExportA(DataSourceOma):
    name = 'export_a'
    delimiter = ';'
    
    struct_type = { 
        'startdate' : DateType(),
        'imsi': StringType(),
        'msisdn': LongType(),
        'k1': FloatType(),
        'k2': FloatType(),
        'k3': FloatType(),
        'k4': FloatType(),
        'k5': FloatType(),
        'k6': FloatType(),
        'k7': FloatType(),
        'k8': FloatType(),
        'k10': FloatType()}

    msisdn      = "msisdn"
    co_id = "co_id"
    date = 'date'
    startdate        = "startdate"
    msisdn_bis  = "msisdn_bis"
    date_bis    = "date_bis"

    #KPis
    k1 = 'k1'
    k2 = 'k2'
    k3 = 'k3'
    k4 = 'k4'
    k5 = 'k5'
    k6 = 'k6'
    k7 = 'k7'
    k8 = 'k8'
    k9 = 'k9'
    k10 = 'k10'

    voice_traffic  = 'voice_traffic'
    call_attempts = 'call_attempts'
    call_setup_failures  =  "call_setup_failures"
    dropped_call_rate  = "dropped_call_rate"
    attach_success_rate =  "attach_success_rate"
    call_setup_time  = "call_setup_time"
    answered_calls = "answered_calls" 
    answer_sucess_ration =  "answer_sucess_ration"
    
    drop_columns = ['imsi']

    # cols_to_rename  =  {''}

    def __init__(self):
        super().__init__()
        # self.start_date =self.end_date - datetime.timedelta(days=30)
        cols_to_drop = [self.k1,self.k2 ,self.k3,self.k4 ,self.k5 ,self.k6 ,self.k7 ,self.k8,self.k10 ]
        self.drop_columns += cols_to_drop
        
    def load_raw_data(self):
        df = super().load_raw_data()
        df = df.withColumnRenamed(self.startdate,self.date)

        return df