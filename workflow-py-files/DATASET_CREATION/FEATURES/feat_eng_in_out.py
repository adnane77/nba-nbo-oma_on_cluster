#%%
from conf_class import Table_nba_nbo
import datetime
from utils import create_spark_session,create_basic_features,create_features_count_consec_days_without_in_out,drop_temp_cols, save_partition_parquet_by_date,add_activation_date,df_activation_date,keep_only_rows_after_activation_date,define_msisdn_window_past
from pyspark.sql.window import Window
import pyspark.sql.functions as F
#%%
def create_features_voice_sum(df,table_name,msisdn_1M,msisdn_2M,msisdn_3M,sum_type,cols_feature):
    
    table_name = table_name.upper()
    col_feature = 'temp_{}_{}'.format(sum_type,table_name)
    print('Creating feature {}'.format(col_feature))
    if sum_type == 'IS_DAY_NO':
        df = df.withColumn(
            col_feature,
            F.when((F.col("temp_COUNT_{}".format(table_name))==0) | (F.col("temp_COUNT_{}".format(table_name)).isNull()), F.lit(1)).otherwise(F.lit(0))
        )
    else:
        df = df.withColumn(
                col_feature,
                sum(F.col(col_name)for col_name in cols_feature)
        )
                                   
    df = (
        
        df.withColumn(
            'temp_{}_{}_3M'.format(sum_type,table_name),
            F.sum(F.col(col_feature)).over(msisdn_3M))
        .withColumn(
            'temp_{}_{}_2M'.format(sum_type,table_name),
            F.sum(F.col(col_feature)).over(msisdn_2M))
        .withColumn(
            'temp_{}_{}_1M'.format(sum_type,table_name),
            F.sum(F.col(col_feature)).over(msisdn_1M))
        .withColumn(
            'AVG_{}_{}_3M'.format(sum_type,table_name),
            F.col('temp_{}_{}_3M'.format(sum_type,table_name))/90)
        .withColumn(
            'AVG_{}_{}_2M'.format(sum_type,table_name),
            F.col('temp_{}_{}_2M'.format(sum_type,table_name))/60) 
        .withColumn(
            'AVG_{}_{}_1M'.format(sum_type,table_name),
            F.col('temp_{}_{}_1M'.format(sum_type,table_name))/30)
        .withColumn(
            'EVOL_AVG_{}_{}_2M-vs-3M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_2M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_3M'.format(sum_type,table_name)))
        .withColumn(
            'EVOL_AVG_{}_{}_1M-vs-2M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_1M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_2M'.format(sum_type,table_name)))
    )

    # df.printSchema()
    
    return df
    
#%%
def create_basic_features_voice(agent_table,table_name,spark,interval_preproc,input_path_msisdn_base,msisdn_1M,msisdn_2M,msisdn_3M,msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1):
    
    # Find preprocessing path according to interval_preproc duration
    agent_table.preprocessing_interval_path_table(agent_table.extraction_date,interval_preproc,table_name)

    # # get msidn_base path preprocessed
    # input_path_msisdn_base = '{}/year=*/month=*/day=*/*.parquet'.format(agent_table.TABLE_DICT['msisdn_base']['preprocessing'])

    #TODO add /*.parquet to function 
    paths_prepropc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['preprocessing']]
    # read dataframe with according paths
    df = spark.read.parquet(*paths_prepropc_data) 
    # %% define columns to be use to create features sum
    agent_table.FEATURE_TABLE_SUM[table_name]['COUNT'] = [col for col in df.columns if agent_table.FEATURE_TABLE_SUM[table_name]['COUNT'][0] in col]
    agent_table.FEATURE_TABLE_SUM[table_name]['DUR'] = [col for col in df.columns if agent_table.FEATURE_TABLE_SUM[table_name]['COUNT'][0] in col]
    # 
    for sum_type, column_value in agent_table.FEATURE_TABLE_SUM[table_name].items():
        df = create_features_voice_sum(df,table_name,msisdn_1M,msisdn_2M,msisdn_3M,sum_type,column_value)
    # 
    # get df_activation_date from base
    df_ACTIV_date = df_activation_date(input_path_msisdn_base,spark) 
    df = add_activation_date(df,df_ACTIV_date)
    df = keep_only_rows_after_activation_date(df,'date')
    #%%
    df = create_features_count_consec_days_without_in_out(df, table_name,msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)
    
    return df    

#%% TODO join tvoice table and create df_voice_all
def join_trafic_voice_in_out(df_in, df_out):
    
    df_in = df_in.drop(F.col('ACTIV_date'))
    df_out = df_out.drop(F.col('ACTIV_date'))
    
    df_in = (
        df_in.withColumnRenamed("msisdn", "msisdn_in")
        .withColumnRenamed("date", "date_in")
        # .withColumnRenamed("year", "year_in")
        # .withColumnRenamed("month", "month_in")
        # .withColumnRenamed("day", "day_in")
    )   

    df = (
        df_out.join(
            df_in,
            [df_out.msisdn == df_in.msisdn_in,
            df_out.date == df_in.date_in],
            "outer")
        .withColumn("msisdn",
                    F.when(F.col("msisdn").isNull(), F.col("msisdn_in")).otherwise(F.col("msisdn")))
        .withColumn("date",
                    F.when(F.col("date").isNull(), F.col("date_in")).otherwise(F.col("date")))
        # .withColumn("year",
        #             F.when(F.col("year").isNull(), F.col("year_in")).otherwise(F.col("year")))
        # .withColumn("month",
        #             F.when(F.col("month").isNull(), F.col("month_in")).otherwise(F.col("month")))
        # .withColumn("day",
        #             F.when(F.col("day").isNull(), F.col("day_in")).otherwise(F.col("day")))       
        .drop(df_in.msisdn_in)
        .drop(df_in.date_in)
        # .drop(df_in.year_in)
        # .drop(df_in.month_in)
        # .drop(df_in.day_in)
    )
    
    return df
#%%
def sum_nan(col1, col2):
    
    return F.when(col1.isNull() & ~col2.isNull(), col2).otherwise(F.when(col2.isNull() & ~col1.isNull(), col1).otherwise(col1+col2))

# %%
def create_features_sum_in_out(df,table_name,sum_type):

    table_name = table_name.upper()
    
    df = (
        df.withColumn(
            'temp_{}_{}'.format(sum_type,table_name), 
            sum_nan(F.col('temp_{}_{}_IN'.format(sum_type,table_name)), F.col('temp_{}_{}_OUT'.format(sum_type,table_name))))
        .withColumn(
            'temp_{}_{}_3M'.format(sum_type,table_name),
            sum_nan(F.col('temp_{}_{}_IN_3M'.format(sum_type,table_name)), F.col('temp_{}_{}_OUT_3M'.format(sum_type,table_name))))
        .withColumn(
            'temp_{}_{}_2M'.format(sum_type,table_name),
            sum_nan(F.col('temp_{}_{}_IN_2M'.format(sum_type,table_name)), F.col('temp_{}_{}_OUT_2M'.format(sum_type,table_name))))
        .withColumn(
            'temp_{}_{}_1M'.format(sum_type,table_name),
            sum_nan(F.col('temp_{}_{}_IN_1M'.format(sum_type,table_name)), F.col('temp_{}_{}_OUT_1M'.format(sum_type,table_name))))
        .withColumn(
            'AVG_{}_{}_3M'.format(sum_type,table_name),
            F.col('temp_{}_{}_3M'.format(sum_type,table_name))/90)
        .withColumn(
            'AVG_{}_{}_2M'.format(sum_type,table_name),
            F.col('temp_{}_{}_2M'.format(sum_type,table_name))/60)
        .withColumn(
            'AVG_{}_{}_1M'.format(sum_type,table_name), 
            F.col('temp_{}_{}_1M'.format(sum_type,table_name))/30)
        .withColumn(
            'EVOL_AVG_{}_{}_2M-vs-3M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_2M'.format(sum_type,table_name))-F.col('AVG_{}_{}_3M'.format(sum_type,table_name)))
        .withColumn(
            'EVOL_AVG_{}_{}_1M-vs-2M'.format(sum_type,table_name), 
            F.col('AVG_{}_{}_1M'.format(sum_type,table_name))-F.col('AVG_{}_{}_2M'.format(sum_type,table_name)))
        )
    
    return df
    
#%%
def create_features_days_in_out(df,table_name,msisdn_1M,msisdn_2M,msisdn_3M):
    table_name = table_name.upper()
    sum_type ='IS_DAY_NO'
    col_feature = 'temp_{}_{}'.format(sum_type,table_name)
    print('Creating feature {}'.format(col_feature))

    df = df.withColumn(
        col_feature,
        F.when((F.col("temp_COUNT_{}_IN".format(table_name))==0) | (F.col("temp_COUNT_{}_OUT".format(table_name)).isNull()), F.lit(1)).otherwise(F.lit(0))
    )
                                   
    df = (
        
        df.withColumn(
            'temp_{}_{}_3M'.format(sum_type,table_name),
            F.sum(F.col(col_feature)).over(msisdn_3M))
        .withColumn(
            'temp_{}_{}_2M'.format(sum_type,table_name),
            F.sum(F.col(col_feature)).over(msisdn_2M))
        .withColumn(
            'temp_{}_{}_1M'.format(sum_type,table_name),
            F.sum(F.col(col_feature)).over(msisdn_1M))
        .withColumn(
            'AVG_{}_{}_3M'.format(sum_type,table_name),
            F.col('temp_{}_{}_3M'.format(sum_type,table_name))/90)
        .withColumn(
            'AVG_{}_{}_2M'.format(sum_type,table_name),
            F.col('temp_{}_{}_2M'.format(sum_type,table_name))/60) 
        .withColumn(
            'AVG_{}_{}_1M'.format(sum_type,table_name),
            F.col('temp_{}_{}_1M'.format(sum_type,table_name))/30)
        .withColumn(
            'EVOL_AVG_{}_{}_2M-vs-3M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_2M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_3M'.format(sum_type,table_name)))
        .withColumn(
            'EVOL_AVG_{}_{}_1M-vs-2M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_1M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_2M'.format(sum_type,table_name)))
    )

    return df
#%%
def create_feature_comparison_in_out(df,table_name,sum_type):
    
    table_name = table_name.upper()
    
    df = (
        df.withColumn(
            'AVG_{}_{}_OUT_vs_IN_3M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_OUT_3M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_IN_3M'.format(sum_type,table_name)))
        .withColumn(
            'AVG_{}_{}_OUT_vs_IN_2M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_OUT_2M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_IN_2M'.format(sum_type,table_name)))
        .withColumn(
            'AVG_{}_{}_OUT_vs_IN_1M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_OUT_1M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_IN_1M'.format(sum_type,table_name)))
        .withColumn(
            'EVOL_AVG_{}_{}_OUT_vs_IN_2M_vs_3M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_OUT_vs_IN_2M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_OUT_vs_IN_3M'.format(sum_type,table_name)))
        .withColumn(
            'EVOL_AVG_{}_{}_OUT_vs_IN_1M_vs_2M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_OUT_vs_IN_1M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_OUT_vs_IN_2M'.format(sum_type,table_name)))
        
    )
    return df
#%%
def create_basic_features_in_out(df_join,agent_table,table_name,spark,input_path_msisdn_base,msisdn_1M,msisdn_2M,msisdn_3M,msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1): 
    
    for sum_type in agent_table.FEATURE_TABLE_SUM[table_name].keys():
        if sum_type != 'IS_DAY_NO':
            df_join = create_features_sum_in_out(df_join,table_name,sum_type)
            df_join = create_feature_comparison_in_out(df_join,table_name,sum_type)

    df_join = create_features_days_in_out(df_join,table_name) 

    # get df_join_activation_date from base
    df_join_ACTIV_date = df_activation_date(input_path_msisdn_base,spark) 
    df_join = add_activation_date(df_join,df_join_ACTIV_date)
    df_join = keep_only_rows_after_activation_date(df_join,'date')
    #%%
    df_join = create_features_count_consec_days_without_in_out(df_join, table_name,msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)


    return df_join      
#%%
def save_and_drop_in_out(df_join,agent_table,table_name_join):
    # drop temp columns and initial columns to drop

    df_join = drop_temp_cols(df_join,agent_table.TABLE_DICT[table_name_join]['drop_columns'])
    
    # find features engineering paths
    agent_table.add_path_by_table
    output_path = agent_table.TABLE_DICT[table_name_join]['features-engineering']

    # save news features partition by date using mode overwrite only for news data
    save_partition_parquet_by_date(df_join,spark,output_path,'date','overwrite')
    print('{} saved partition by date into {}'.format(table_name_join,agent_table.TABLE_DICT[table_name_join]['preprocessing']))
     
#%%
def create_features_count_consec_days_without_in_out(df,table_name, msisdn_Mminus1, msisdn_Mminus2, msisdn_Mminus3):
    """Create features from numbers days to maximun number without use of the features 

    Args:
        df (_object_): _spark dataframe_
        table_name (_string_): _description_
        msisdn_Mminus1 (_window_): _description_
        msisdn_Mminus2 (_window_): _description_
        msisdn_Mminus3 (_window_): _description_

    Returns:
        _spark dataframe_: _Dataframe with new features with avg and evolution of it_
    """
    table_name = table_name.upper()
    col_MSISDN = 'msisdn' 
    col_DATE = 'date'
    
    df = (
        df.withColumn(
            "temp_start_streak_{}".format(table_name),
            F.when(F.col("temp_IS_DAY_NO_{}".format(table_name)) != F.lead("temp_IS_DAY_NO_{}".format(table_name), -1).over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)), 1).otherwise(0))
        .withColumn(
            "temp_streak_{}_id".format(table_name),
            F.sum("temp_start_streak_{}".format(table_name)).over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)))
        .withColumn(
            "temp_streak_{}_counter".format(table_name),
            F.row_number().over(Window.partitionBy([c for c in [col_MSISDN, "temp_streak_{}_id".format(table_name)]]).orderBy(col_DATE)))
        .withColumn(
             "temp_streak_{}_counter_0".format(table_name),
             F.col("temp_streak_{}_counter".format(table_name))*F.col("temp_IS_DAY_NO_{}".format(table_name)))
        .withColumn(
             "MAX_CONSEC_DAYS_NO_{}_M-3".format(table_name),
             F.max("temp_streak_{}_counter_0".format(table_name)).over(msisdn_Mminus3))
        .withColumn(
             "MAX_CONSEC_DAYS_NO_{}_M-2".format(table_name),
             F.max("temp_streak_{}_counter_0".format(table_name)).over(msisdn_Mminus2))
        .withColumn(
             "MAX_CONSEC_DAYS_NO_{}_M-1".format(table_name),
             F.max("temp_streak_{}_counter_0".format(table_name)).over(msisdn_Mminus1))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_NO_{}_M-2_vs_M-3".format(table_name),
            F.col("MAX_CONSEC_DAYS_NO_{}_M-2".format(table_name))-F.col("MAX_CONSEC_DAYS_NO_{}_M-3".format(table_name)))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_NO_{}_M-1_vs_M-2".format(table_name),
            F.col("MAX_CONSEC_DAYS_NO_{}_M-1".format(table_name))-F.col("MAX_CONSEC_DAYS_NO_{}_M-2".format(table_name)))
        )
  
    return df
  
#%%
def features_eng_voice(agent_table,spark,interval_preproc,input_path_msisdn_base,msisdn_1M,msisdn_2M,msisdn_3M,msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1):
    # create features for voice in and out 
    table_name_join = 'traffic_voice'

    features_table_dict = {'in':None,
                        'out':None   
                        } 

    for keys_tables in features_table_dict.keys():
        print(keys_tables)
        table_name = '{}_{}'.format(table_name_join,keys_tables)
        features_table_dict[keys_tables] = create_basic_features_voice(agent_table,table_name,spark,interval_preproc,input_path_msisdn_base,msisdn_1M,msisdn_2M,msisdn_3M,msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)

    df_join = join_trafic_voice_in_out(features_table_dict['in'],features_table_dict['out'])
    df_join = create_basic_features_in_out(df_join,agent_table,table_name_join,spark,input_path_msisdn_base,msisdn_1M,msisdn_2M,msisdn_3M,msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)

    # TODO add drop columns and save for traffic_voice
    save_and_drop_in_out(df_join,agent_table,table_name_join)

    # df_join = drop_temp_cols(df_join,agent_table.TABLE_DICT[table_name_join]['drop_columns'])
    
    # # find features engineering paths
    # agent_table.add_path_by_table
    # output_path = agent_table.TABLE_DICT[table_name_join]['features-engineering']

    # # save news features partition by date using mode overwrite only for news data
    # save_partition_parquet_by_date(df_join,spark,output_path,'date','overwrite')
    # print('{} saved partition by date into {}'.format(table_name_join,agent_table.TABLE_DICT[table_name_join]['preprocessing']))
    
    # return df_join
#%%
def features_eng_sms(agent_table,spark,table_name_join,interval_preproc,msisdn_3M, msisdn_2M, msisdn_1M, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1):
    # Find preprocessing path according to interval_preproc duration
    agent_table.preprocessing_interval_path_table(agent_table.extraction_date,interval_preproc,table_name_join)

    # # get msidn_base path preprocessed
    # input_path_msisdn_base = '{}/year=*/month=*/day=*/*.parquet'.format(agent_table.TABLE_DICT['msisdn_base']['preprocessing'])

    #TODO add /*.parquet to function 
    paths_prepropc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name_join]['preprocessing']]
    # read dataframe with according paths
    df = spark.read.parquet(*paths_prepropc_data) 
    
    features_table_dict = {'in':None,
                    'out':None
                    } 
    
    for keys_tables in features_table_dict.keys():
        print(keys_tables)
        table_name = '{}_{}'.format(table_name_join,keys_tables)
        # create basic features
        df = create_basic_features(df,spark,table_name,agent_table,msisdn_3M, msisdn_2M, msisdn_1M, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)
    
    return df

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
    
    # get msidn_base path preprocessed
    input_path_msisdn_base = '{}/year=*/month=*/day=*/*.parquet'.format(agent_table.TABLE_DICT['msisdn_base']['preprocessing'])
    # Features engineering for traffic_voice
    features_eng_voice(agent_table,spark,interval_preproc,input_path_msisdn_base,msisdn_1M,msisdn_2M,msisdn_3M,msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)


    # Features engineering for refill
    table_name = 'sms'
    features_eng_sms(agent_table,spark,table_name,interval_preproc,msisdn_3M, msisdn_2M, msisdn_1M, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)

# %%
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