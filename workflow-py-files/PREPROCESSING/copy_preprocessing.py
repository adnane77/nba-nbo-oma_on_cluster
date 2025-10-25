#%%
# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from utils import create_spark_session,save_partition_parquet_by_date
from pyspark.sql.types import *
from conf_class import Table_nba_nbo
# %%
# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def generate_preproc_path_ini(table_name, step):
    # return '{}/temp/preproc_{}.parquet'.format(agent_table.TABLE_DICT[table_name]['preprocessing'],str(step))
    return f"gs://nba-nbo-use-cases-prod/{table_name}/test/preproc_{str(step)}.parquet/initial-training"


# %%
def main(agent_table):
    keys_dict = set(agent_table.TABLE_DICT.keys())
    excludes = set(['sc_complement','sc_change','adm','traffic_data'])
    input_copy_path_dict = {'traffic_data':'gs://nba-nbo-use-cases-prod/traffic_data/test/preproc_2.parquet/initial-training'}

    for keys_table in keys_dict.difference(excludes):
        input_copy_path = generate_preproc_path_ini(keys_table, step='final')
        input_copy_path_dict[keys_table]=input_copy_path

    for table_name, input_copy_path in input_copy_path_dict.items():
        print('Dealing with table : '.format(table_name))
        # print(input_copy_path)
        # print(agent_table.TABLE_DICT[table_name]['preprocessing'])
        df = spark.read.parquet(input_copy_path)
        save_partition_parquet_by_date(df,spark,agent_table.TABLE_DICT[table_name]['preprocessing'],'date',saving_mode='append')    
        print('{} saved partition by date into {}'.format(table_name,agent_table.TABLE_DICT[table_name]['preprocessing']))

#%%
if __name__ == "__main__":    
    
    spark = create_spark_session('OMA_COPY_PREPROCESSING')
    print('cloud function lauch')
    # agent_table = Table_nba_nbo()
    # main(agent_table)