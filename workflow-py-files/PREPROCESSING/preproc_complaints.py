#%%
# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from utils import create_spark_session, w_unbounded_preceding_v2,fill_forward,fill_backward,save_partition_parquet_by_date, preproccesing_basic_table,generate_series_dates_between,get_last_table_extract,w_unbounded_preceding_v1,w_unbounded_following
from pyspark.sql.types import *
from conf_class import Table_nba_nbo
import datetime
import pyspark.sql.functions as F
from pyspark.sql.window import Window
import datetime
from functools import reduce
from google.cloud import storage
#%%
spark = create_spark_session("process_OMA")
# define var today_date if extraction date is different than yesterday-> put it as args when Table_nba_nbo is declared : agent_table = Table_nba_nbo(today_date)
# create object table to access all path for each table
today_date = datetime.date(2022,9,16)
agent_table = Table_nba_nbo(today_date)
# %%
agent_table.extraction_date
# %%
# 0. READING LAST EXTRACT WITH PYSPARK
table_name = 'crm_complaints'
print('Preprocessin table : {} '.format(table_name))    
# find table schema and read csv file from last extracted files
# table_schema = agent_table.get_table_schema(table_name)
last_file = get_last_table_extract(agent_table.GCP_PATH['raw-data']['path'],table_name,agent_table.extraction_date)
input_path = '{}/{}.csv'.format(agent_table.TABLE_DICT[table_name]['raw-data'],last_file)
# df = spark.read.option("header",True).option("delimiter", agent_table.TABLE_DICT[table_name]['csv_delimiter']).schema(table_schema).csv(input_path)
df = spark.read.option("header",True).option("delimiter", agent_table.TABLE_DICT[table_name]['csv_delimiter']).csv(input_path)
#%%
df = spark.read.option('header',True).option('delimiter',':').csv(input_path)
# %%
df.printSchema()
# %%
df.show(5)
# %%
agent_table.TABLE_DICT[table_name]['raw-data']
# %%
agent_table.TABLE_DICT[table_name]['csv_delimiter']
# %%
