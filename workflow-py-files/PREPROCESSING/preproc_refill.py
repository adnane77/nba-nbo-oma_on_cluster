#%%
from utils import create_spark_session, save_partition_parquet_by_date, preproccesing_basic_table,get_last_table_extract
from pyspark.sql.types import *
from conf_class import Table_nba_nbo
import pyspark.sql.functions as F
#%%
def groupby_msisdn_date_refill(df):
    
    cols_to_drop = ['channel2', 'refill_type', 'segment1', 'segment2', 'rate_plan']
    df = df.drop(*cols_to_drop)

    df_grouped = df.groupBy("msisdn", "refill_date").agg(F.sum("refill_amount")).withColumnRenamed("sum(refill_amount)", "refill_amount")
    
    return df_grouped  
#%%
def main(agent_table,table_name):
    print('Preprocessin table : {} '.format(table_name))
    # Get new data
    table_schema = agent_table.get_table_schema(table_name)
    last_file = get_last_table_extract(agent_table.GCP_PATH['raw-data']['path'],table_name,agent_table.extraction_date)
    input_path = '{}/{}.csv'.format(agent_table.TABLE_DICT[table_name]['raw-data'],last_file)
    df = spark.read.option("header",True).option("delimiter", agent_table.TABLE_DICT[table_name]['csv_delimiter']).schema(table_schema).csv(input_path)
    # Group by msisdn since in refill table we can have more tahn one entry for a msisdn
    df = groupby_msisdn_date_refill(df)
    # Deal with msisdn and date column then convert to base format
    df = preproccesing_basic_table(agent_table,table_name,spark,df=df)
    # save table preproc partition by date 
    # TODO check if append or owerwrite is better to save -> use OVERWRITE but only if it's overwrite specifiy for partition by date
    save_partition_parquet_by_date(df,spark,agent_table.TABLE_DICT[table_name]['preprocessing'],'date',saving_mode='append')
    print('{} saved partition by date into {}'.format(table_name,agent_table.TABLE_DICT[table_name]['preprocessing']))

#%%
if __name__ == '__main__':
    # create spark session
    spark = create_spark_session('preprocessing-oma')
    # define var today_date if extraction date is different than yesterday-> put it as args when Table_nba_nbo is declared
    # create object table to access all path for each table
    agent_table = Table_nba_nbo()
    # define table name 
    table_name = 'refill'
    # preprocess table
    main(agent_table,table_name)

