#%%
from utils import create_spark_session, save_partition_parquet_by_date, preproccesing_basic_table, get_last_table_extract
from pyspark.sql.types import *
from conf_class import Table_nba_nbo
import datetime
import pyspark.sql.functions as F
#%%
def main(agent_table,table_name):
    print('Preprocessin table : {} '.format(table_name))
    # Deal with msisdn and date column then convert to base format
    df = preproccesing_basic_table(agent_table,table_name,spark)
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
    # find path of new files for all table
    agent_table.add_last_extract_file_path
    # list of table concerned by this preprocessing
    list_table = ['traffic_data',
                'traffic_sms',
                'traffic_voice_in',
                'traffic_voice_out',
                # 'refill'
                ]    
    # preprocess each table
    for table_name in list_table:
        main(agent_table,table_name)
    
    # join traffic voice in and out NO NEED TO JOIN AND SAVE DATA FOR NOTHING USE JOIN BEFORE CREATING FEATURES
    # join_voice_in_out(agent_table)
