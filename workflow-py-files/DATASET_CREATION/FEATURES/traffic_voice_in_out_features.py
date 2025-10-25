# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *
from conf_class import Table_nba_nbo
# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def sum_nan(col1, col2):
    
    return F.when(col1.isNull() & ~col2.isNull(), col2).otherwise(F.when(col2.isNull() & ~col1.isNull(), col1).otherwise(col1+col2))

def create_features_count_calls(df):
    
    df = (
        df.withColumn(
            "temp_COUNT_TRAFFIC_VOICE", 
            sum_nan(F.col("COUNT_TRAFFIC_VOICE_IN"), F.col("COUNT_TRAFFIC_VOICE_OUT")))
        .withColumn(
            "temp_COUNT_TRAFFIC_VOICE_3M",
            sum_nan(F.col("COUNT_TRAFFIC_VOICE_IN_3M"), F.col("COUNT_TRAFFIC_VOICE_OUT_3M")))
        .withColumn(
            "temp_COUNT_TRAFFIC_VOICE_2M",
            sum_nan(F.col("COUNT_TRAFFIC_VOICE_IN_2M"), F.col("COUNT_TRAFFIC_VOICE_OUT_2M")))
        .withColumn(
            "temp_COUNT_TRAFFIC_VOICE_1M",
            sum_nan(F.col("COUNT_TRAFFIC_VOICE_IN_1M"), F.col("COUNT_TRAFFIC_VOICE_OUT_1M")))
        .withColumn(
            "AVG_COUNT_TRAFFIC_VOICE_3M",
            F.col("temp_COUNT_TRAFFIC_VOICE_3M")/90)
        .withColumn(
            "AVG_COUNT_TRAFFIC_VOICE_2M",
            F.col("temp_COUNT_TRAFFIC_VOICE_2M")/60)
        .withColumn(
            "AVG_COUNT_TRAFFIC_VOICE_1M", 
            F.col("temp_COUNT_TRAFFIC_VOICE_1M")/30)
        .withColumn(
            "EVOL_AVG_COUNT_TRAFFIC_VOICE_2M-vs-3M",
            F.col("AVG_COUNT_TRAFFIC_VOICE_2M")-F.col("AVG_COUNT_TRAFFIC_VOICE_3M"))
        .withColumn(
            "EVOL_AVG_COUNT_TRAFFIC_VOICE_1M-vs-2M", 
            F.col("AVG_COUNT_TRAFFIC_VOICE_1M")-F.col("AVG_COUNT_TRAFFIC_VOICE_2M"))
        )
    
    return(df)

def create_features_dur_calls(df):
    
    df = (
        df.withColumn(
            "temp_DUR_TRAFFIC_VOICE", 
            sum_nan(F.col("DUR_TRAFFIC_VOICE_IN"), F.col("DUR_TRAFFIC_VOICE_OUT")))
        .withColumn(
            "temp_DUR_TRAFFIC_VOICE_3M",
            sum_nan(F.col("DUR_TRAFFIC_VOICE_IN_3M"), F.col("DUR_TRAFFIC_VOICE_OUT_3M")))
        .withColumn(
            "temp_DUR_TRAFFIC_VOICE_2M",
            sum_nan(F.col("DUR_TRAFFIC_VOICE_IN_2M"), F.col("DUR_TRAFFIC_VOICE_OUT_2M")))
        .withColumn(
            "temp_DUR_TRAFFIC_VOICE_1M",
            sum_nan(F.col("DUR_TRAFFIC_VOICE_IN_1M"), F.col("DUR_TRAFFIC_VOICE_OUT_1M")))
        .withColumn(
            "AVG_DUR_TRAFFIC_VOICE_3M", 
            F.col("temp_DUR_TRAFFIC_VOICE_3M")/F.col("temp_COUNT_TRAFFIC_VOICE_3M"))
        .withColumn(
            "AVG_DUR_TRAFFIC_VOICE_2M", 
            F.col("temp_DUR_TRAFFIC_VOICE_2M")/F.col("temp_COUNT_TRAFFIC_VOICE_2M"))
        .withColumn(
            "AVG_DUR_TRAFFIC_VOICE_1M",
            F.col("temp_DUR_TRAFFIC_VOICE_1M")/F.col("temp_COUNT_TRAFFIC_VOICE_1M"))
        .withColumn(
            "EVOL_AVG_DUR_TRAFFIC_VOICE_2M-vs-3M",
            F.col("AVG_DUR_TRAFFIC_VOICE_2M")-F.col("AVG_DUR_TRAFFIC_VOICE_3M"))
        .withColumn(
            "EVOL_AVG_DUR_TRAFFIC_VOICE_1M-vs-2M", 
            F.col("AVG_DUR_TRAFFIC_VOICE_1M")-F.col("AVG_DUR_TRAFFIC_VOICE_2M"))
        )
    
    return df

def create_features_no_calls(df, msisdn_3M, msisdn_2M, msisdn_1M):
    
    df = (
        df.withColumn(
            "temp_IS_DAY_NO_TRAFFIC_VOICE", 
            F.when((F.col("temp_COUNT_TRAFFIC_VOICE")==0) | (F.col("temp_COUNT_TRAFFIC_VOICE").isNull()), F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_DAYS_NO_TRAFFIC_VOICE_3M", 
            F.sum("temp_IS_DAY_NO_TRAFFIC_VOICE").over(msisdn_3M))
        .withColumn(
            "temp_DAYS_NO_TRAFFIC_VOICE_2M", 
            F.sum("temp_IS_DAY_NO_TRAFFIC_VOICE").over(msisdn_2M))
        .withColumn(
            "temp_DAYS_NO_TRAFFIC_VOICE_1M", 
            F.sum("temp_IS_DAY_NO_TRAFFIC_VOICE").over(msisdn_1M))
        .withColumn(
            "AVG_DAYS_NO_TRAFFIC_VOICE_3M", 
            F.col("temp_DAYS_NO_TRAFFIC_VOICE_3M")/90)
        .withColumn(
            "AVG_DAYS_NO_TRAFFIC_VOICE_2M", 
            F.col("temp_DAYS_NO_TRAFFIC_VOICE_2M")/60)
        .withColumn(
            "AVG_DAYS_NO_TRAFFIC_VOICE_1M", 
            F.col("temp_DAYS_NO_TRAFFIC_VOICE_1M")/30)
        .withColumn(
            "EVOL_AVG_DAYS_NO_TRAFFIC_VOICE_2M-vs-3M", 
            F.col("AVG_DAYS_NO_TRAFFIC_VOICE_2M") - F.col("AVG_DAYS_NO_TRAFFIC_VOICE_3M"))
        .withColumn(
            "EVOL_AVG_DAYS_NO_TRAFFIC_VOICE_1M-vs-2M", 
            F.col("AVG_DAYS_NO_TRAFFIC_VOICE_1M") - F.col("AVG_DAYS_NO_TRAFFIC_VOICE_2M"))
        )
    
    return df

def add_activation_date(df, df_ACTIV_date):
    
    df = (
        df.join(
            df_ACTIV_date,
            [df.msisdn == df_ACTIV_date.msisdn],
            "left")
        .drop(df_ACTIV_date.msisdn)
    )
    
    return df

def create_features_count_consec_days_no_calls(col_MSISDN, col_DATE, df, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1):
  
    df = (
        df.withColumn(
            "temp_start_streak",
            F.when(col("temp_IS_DAY_NO_TRAFFIC_VOICE") != F.lead("temp_IS_DAY_NO_TRAFFIC_VOICE", -1).over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)), 1).otherwise(0))
        .withColumn(
            "temp_streak_id",
            F.sum("temp_start_streak").over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)))
        .withColumn(
            "temp_streak_counter",
            F.row_number().over(Window.partitionBy([c for c in [col_MSISDN, "temp_streak_id"]]).orderBy(col_DATE)))
        .withColumn(
            "temp_streak_counter_0",
            F.col("temp_streak_counter")*F.col("temp_IS_DAY_NO_TRAFFIC_VOICE"))
        .withColumn(
            "MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-3",
            F.max("temp_streak_counter_0").over(msisdn_Mminus3))
        .withColumn(
            "MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2",
            F.max("temp_streak_counter_0").over(msisdn_Mminus2))
        .withColumn(
            "MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1",
            F.max("temp_streak_counter_0").over(msisdn_Mminus1))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2_vs_M-3",
            F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-3"))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1_vs_M-2",
            F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2"))
        )
  
    return df

def create_feature_comparison_calls_in_out(df):
    df = (
        df.withColumn(
            "AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_3M",
            F.col("AVG_COUNT_TRAFFIC_VOICE_OUT_3M") - F.col("AVG_COUNT_TRAFFIC_VOICE_IN_3M"))
        .withColumn(
            "AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_2M",
            F.col("AVG_COUNT_TRAFFIC_VOICE_OUT_2M") - F.col("AVG_COUNT_TRAFFIC_VOICE_IN_2M"))
        .withColumn(
            "AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_1M",
            F.col("AVG_COUNT_TRAFFIC_VOICE_OUT_1M") - F.col("AVG_COUNT_TRAFFIC_VOICE_IN_1M"))
        .withColumn(
            "EVOL_AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_2M_vs_3M",
            F.col("AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_2M") - F.col("AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_3M"))
        .withColumn(
            "EVOL_AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_1M_vs_2M",
            F.col("AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_1M") - F.col("AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_2M"))
        .withColumn(
            "AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_3M",
            F.col("AVG_DUR_TRAFFIC_VOICE_OUT_3M") - F.col("AVG_DUR_TRAFFIC_VOICE_IN_3M"))
        .withColumn(
            "AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_2M",
            F.col("AVG_DUR_TRAFFIC_VOICE_OUT_2M") - F.col("AVG_DUR_TRAFFIC_VOICE_IN_2M"))
        .withColumn(
            "AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_1M",
            F.col("AVG_DUR_TRAFFIC_VOICE_OUT_1M") - F.col("AVG_DUR_TRAFFIC_VOICE_IN_1M"))
        .withColumn(
            "EVOL_AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_2M_vs_3M",
            F.col("AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_2M") - F.col("AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_3M"))
        .withColumn(
            "EVOL_AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_1M_vs_2M",
            F.col("AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_1M") - F.col("AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_2M"))
    )
    return df
#%%
def join_voice_in_out(agent_table,interval_preproc):
    
    table_name_join = 'traffic_voice'
    # begin_date = datetime.datetime.strptime(get_last_table_extract(agent_table.GCP_PATH['raw-data']['path'],'traffic_data',agent_table.extraction_date).split('_')[0],'%Y%m%d')
    
    # interval_preproc = (agent_table.extraction_date - begin_date.date()).days
    join_table_dict = {'in':None,
                        'out':None   
                        } 
    # Find features engineering path according to interval_preproc duration
    agent_table.features_engineering_interval_path(agent_table.extraction_date,interval_preproc)
        
    for keys_tables in join_table_dict.keys():
        table_name = '{}_{}'.format(table_name_join,keys_tables)
        #TODO No need for following step /*.parquet is not necessary
        paths_preproc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['features-engineering']]
        # read dataframe with according paths
        join_table_dict[keys_tables] = spark.read.parquet(*paths_preproc_data)

    join_table_dict['in'] = join_table_dict['in'].drop(F.col('ACTIV_date'))
    join_table_dict['out'] = join_table_dict['out'].drop(F.col('ACTIV_date'))
    
    join_table_dict['in'] = (
        join_table_dict['in'].withColumnRenamed("msisdn", "msisdn_in")
        .withColumnRenamed("date", "date_in")
    )   

    df = (
        join_table_dict['out'].join(
            join_table_dict['in'],
            [join_table_dict['out'].msisdn == join_table_dict['in'].msisdn_in,
            join_table_dict['out'].date == join_table_dict['in'].date_in],
            "outer")
        .withColumn("msisdn",
                    F.when(F.col("msisdn").isNull(), F.col("msisdn_in")).otherwise(F.col("msisdn")))
        .withColumn("date",
                    F.when(F.col("date").isNull(), F.col("date_in")).otherwise(F.col("date")))
    
        .drop(join_table_dict['in'].msisdn_in)
        .drop(join_table_dict['in'].date_in)
    )

    return df
    # table_name = '{}_in_out'.format(table_name_join)

    # agent_table.TABLE_DICT[table_name]['preprocessing']

    # save_partition_parquet_by_date(df,spark,agent_table.TABLE_DICT[table_name]['preprocessing'],'date',saving_mode='append')
    # print('{} saved partition by date into {}'.format(table_name,agent_table.TABLE_DICT[table_name]['preprocessing']))
    
# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(agent_table,table_name,interval_preproc,col_MSISDN_ini, col_DATE_ini, col_MSISDN, col_DATE, source_table_name):
    
    msisdn_3M = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 0)
    msisdn_2M = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 0)
    msisdn_1M = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
    msisdn_Mminus3 = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 60)
    msisdn_Mminus2 = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 30)
    msisdn_Mminus1 = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
    
    # ADD TO AUTOMATE EASILY - COMMENT ALL UNUSED SAVING
    # # Find preprocessing path according to interval_preproc duration
    # agent_table.preprocessing_interval_path_table(agent_table.extraction_date,interval_preproc,table_name)
    # #TODO add /*.parquet to function 
    # paths_prepropc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['preprocessing']]
    # # read dataframe with according paths
    # df = spark.read.parquet(*paths_prepropc_data)   
    
    # TODO to solve issue : update join of feat_eng and not of prepoc 
    # instead of reading from preproc join of in and out join is done here to create features and save only new one without a fist step of saving the join table
    df = join_voice_in_out(agent_table,interval_preproc)
    
    
    # input_path = generate_preproc_path_ini(source_table_name, step="final")
    # df = spark.read.parquet(input_path)
    df = rename_msisdn_date_columns(df, col_MSISDN_ini, col_DATE_ini, col_MSISDN, col_DATE)
    df = create_features_count_calls(df)
    # print("   writing traffic_voice_in_out_features_0 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=0)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")

    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=0))
    df = create_features_dur_calls(df)
    # print("   writing traffic_voice_in_out_features_1 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=1)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")
    
    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=1))
    df = create_features_no_calls(df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing traffic_voice_in_out_features_2 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=2)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")
    
    input_path_msisdn_base = agent_table.TABLE_DICT['msisdn_base']['preprocessing']
    # input_path_msisdn_base = generate_preproc_path_ini(source_table_name="msisdn_base", step="final")
    df_ACTIV_date = df_activation_date(input_path_msisdn_base, spark)
    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=2))
    df = add_activation_date(df, df_ACTIV_date)
    df = keep_only_rows_after_activation_date(df, col_DATE)
    df = create_features_count_consec_days_no_calls(col_MSISDN, col_DATE, df, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)
    # print("   writing traffic_voice_in_out_features_3 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=3)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()    
    # print("      done.")

    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=3))
    df = create_feature_comparison_calls_in_out(df)
    initial_cols_to_drop = initial_cols_to_drop_by_table[source_table_name]
    df = drop_temp_cols(df, initial_cols_to_drop)
    # print("   writing traffic_voice_in_out_features_final ...")
    # if "year" not in df.columns:
    #     df = df.withColumn("year", F.year("date"))
    # if "month" not in df.columns:
    #     df = df.withColumn("month", F.month("date"))
    # if "day" not in df.columns:            
    #     df = df.withColumn("day", F.dayofmonth("date"))   
    # output_path = generate_feature_eng_path_ini(source_table_name, step="final")
    # df.write.format("parquet").mode("overwrite").partitionBy("year", "month", "day").option("path", output_path).save()
    # print("      done.") 
    
    # find features engineering paths
    agent_table.add_path_by_table
    output_path = agent_table.TABLE_DICT[table_name]['features-engineering']

    # save news features partition by date using mode append only for news data
    save_partition_parquet_by_date(df,spark,output_path,'date','append')
    print('{} saved partition by date into {}'.format(table_name,agent_table.TABLE_DICT[table_name]['preprocessing']))
    
    
    print("DONE!")

# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~    
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")

    agent_table = Table_nba_nbo()

    interval_preproc = 100

    table_name = 'traffic_voice_in_out'

    print('traffic_voice_in_out_features.py launched!')
    main(agent_table,table_name,interval_preproc,
        col_MSISDN_ini = "msisdn",
         col_DATE_ini = "date",
         col_MSISDN = "msisdn",
         col_DATE = "date",
         source_table_name = "traffic_voice_in_out")