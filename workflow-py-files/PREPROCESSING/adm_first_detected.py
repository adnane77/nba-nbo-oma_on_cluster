from utils import create_spark_session,save_partition_parquet_by_date
from conf_class import Table_nba_nbo
import pyspark.sql.functions  as F
from pyspark.sql.functions import lit
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number 
import datetime
# %% FUNCTION DECLARATION

def create_first_detected(agent_table,input_path,spark,extraction_date):
    """From input path add columns with today_date as first_detected date

    Args:
        input_path (_string_): path of new adm table
        spark (_object_): spark session created
        today_date (_date_): date of extraction of table
        
    Returns:
        _spark dataframe_ : with first detected column added
    """
    table_name = 'adm'
    # get table schema
    table_schema = agent_table.get_table_schema(table_name)
    # get new adm table from gcp as spark dataframe
    df = spark.read.option("header",True).option("delimiter", agent_table.TABLE_DICT[table_name]['csv_delimiter']).schema(table_schema).csv(input_path)
    # add columns with today date as first_detected device
    df = df.withColumn('first_detected',lit(extraction_date))
    
    return df
#%% 

def save_new_tac(df,spark,agent_table):
    """_summary_

    Args:
        df (_type_): _description_
        spark (_type_): _description_
        today_date (_date_): _description_

    Returns:
        _type_: _description_
    """
    
    # get history table for adm
    adm_input_path = '{}/year=*/month=*/day=*/*.parquet'.format(agent_table.TABLE_DICT['adm']['preprocessing'])
    df_history = spark.read.parquet(adm_input_path)
    # define window to get only last date of each MSISDN and sort df_history
    # TODO rename first_detected with date ?? TODO same MSISDN
    window_tac = Window.partitionBy(F.col('MSISDN')).orderBy(F.col('first_detected').desc())
    df_sort = df_history.withColumn('row',row_number().over(window_tac)) \
                .filter(F.col('row') == 1).drop('row')
    # get df with only MSISDN with new TAC
    new_tac = df.join(df_sort,on='tac',how='left_anti')
    
    # Prind extract of table to see if device has been change
    print('New tac table : ')
    new_tac.show(5)

    save_partition_parquet_by_date(new_tac,spark,agent_table.TABLE_DICT['adm']['preprocessing'],'first_detected','append')
    
#%%
def main():
    # create spark session
    spark = create_spark_session('oma-session')
    # get today_date of table as day + 2 of extraction date
    # today_date = datetime.date(2022,10,24)
    # get last file upload
    # agent_table = Table_nba_nbo(today_date)
    agent_table = Table_nba_nbo()
    print('Preprocessing adm table with date of extraction as {}'.format(agent_table.extraction_date))
    # add first_detected columns to df using adm raw-data path, new file name is generated with property
    df = create_first_detected(agent_table,agent_table.add_last_extract_file_path['adm']['raw-data'],spark,agent_table.extraction_date)
    # find MSISDN who change tac and only save new tac value to gcp
    save_new_tac(df,spark,agent_table)
    print('adm saved partition by date into {}'.format(agent_table.TABLE_DICT['adm']['preprocessing']))
    
# %% LAUCHN
if __name__ == '__main__':
    main()

# %%
