#%%
from conf_class import Table_nba_nbo
import datetime
from utils import create_spark_session,create_basic_features,drop_temp_cols, save_partition_parquet_by_date,add_activation_date,create_features_sum,create_features_count_consec_days_without,define_msisdn_window_past
from pyspark.sql.window import Window
import pyspark.sql.functions as F

#%%
def features_eng_traffic_data(agent_table,spark,table_name,interval_preproc,msisdn_3M, msisdn_2M, msisdn_1M, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1):

    
    # Find preprocessing path according to interval_preproc duration
    agent_table.preprocessing_interval_path_table(agent_table.extraction_date,interval_preproc,table_name)
    #TODO add /*.parquet to function 
    paths_prepropc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['preprocessing']]
    # read dataframe with according paths
    df = spark.read.parquet(*paths_prepropc_data)   

    # create basic features
    df = create_basic_features(df,spark,table_name,agent_table,msisdn_3M, msisdn_2M, msisdn_1M, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)
    
    # drop temp columns and initial columns to drop
    df = drop_temp_cols(df,agent_table.TABLE_DICT[table_name]['drop_columns'])
    
    # find features engineering paths
    agent_table.add_path_by_table
    output_path = agent_table.TABLE_DICT[table_name]['features-engineering']

    # save news features partition by date using mode append only for news data
    save_partition_parquet_by_date(df,spark,output_path,'date','append')
    print('{} saved partition by date into {}'.format(table_name,agent_table.TABLE_DICT[table_name]['preprocessing']))
    
def features_eng_refill(agent_table,spark,table_name,interval_preproc,msisdn_3M, msisdn_2M, msisdn_1M, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1):
    
    # Find preprocessing path according to interval_preproc duration
    agent_table.preprocessing_interval_path_table(agent_table.extraction_date,interval_preproc,table_name)
    #TODO add /*.parquet to function 
    paths_prepropc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['preprocessing']]
    # read dataframe with according paths
    df = spark.read.parquet(*paths_prepropc_data)   
    
    # create sum features 
    for sum_type,sum_value in agent_table.FEATURE_TABLE_SUM[table_name].items():
        for col_feature in sum_value:
            print('Create features {} for table {}'.format(sum_type,table_name))
            df = create_features_sum(df,table_name,col_feature,msisdn_1M,msisdn_2M,msisdn_3M,sum_type)
    
     
    # drop temp columns and initial columns to drop
    df = drop_temp_cols(df,agent_table.TABLE_DICT[table_name]['drop_columns'])
    
    # find features engineering paths
    agent_table.add_path_by_table
    output_path = agent_table.TABLE_DICT[table_name]['features-engineering']

    # save news features partition by date using mode append only for news data
    save_partition_parquet_by_date(df,spark,output_path,'date','append')
    print('{} saved partition by date into {}'.format(table_name,agent_table.TABLE_DICT[table_name]['preprocessing']))
    
#%%
def main(agent_table,interval_preproc):
    # Define columns names
    col_MSISDN = 'msisdn'
    col_DATE = 'date'    
    # Define windows TODO to add to a dict in conf_class in init de la class generate windows
    msisdn_3M = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 0)
    msisdn_2M = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 0)
    msisdn_1M = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
    msisdn_Mminus3 = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 60)
    msisdn_Mminus2 = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 30)
    msisdn_Mminus1 = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)  
    
    # Features engineering for traffic_data
    table_name = 'traffic_data'
    features_eng_traffic_data(agent_table,spark,table_name,interval_preproc,msisdn_3M, msisdn_2M, msisdn_1M, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)
    
    # Features engineering for refill
    table_name = 'refill'
    features_eng_refill(agent_table,spark,table_name,interval_preproc,msisdn_3M, msisdn_2M, msisdn_1M, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)
#%%
if __name__ == '__main__':
    # create spark session
    spark = create_spark_session('features-engineering-oma')
    # define var today_date if extraction date is different than yesterday-> put it as args when Table_nba_nbo is declared
    # create object table to access all path for each table
    agent_table = Table_nba_nbo()
    # today_date = datetime.date(2022,10,4)
    # agent_table = Table_nba_nbo(today_date)

    # create features with specify duration
    interval_preproc = 100
    main(agent_table,interval_preproc)


# %%