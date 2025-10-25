# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *
from conf_class import Table_nba_nbo
# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def define_msisdn_window_past(col_MSISDN, col_DATE, num_days_start, num_days_end):

    days = lambda i: i * 86400

    msisdn_window = (
        Window()
        .partitionBy(F.col(col_MSISDN))
        .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
        .rangeBetween(-days(num_days_start), -days(num_days_end))
    )
  
    return msisdn_window

def create_features_volume_data(col_VOLUME_DATA, df, msisdn_3M, msisdn_2M, msisdn_1M):
  
    df = (
        df.withColumn(
            "temp_VOLUME_TRAFFIC_DATA_3M",
            F.sum(F.col(col_VOLUME_DATA)).over(msisdn_3M))
        .withColumn(
            "temp_VOLUME_TRAFFIC_DATA_2M",
            F.sum(F.col(col_VOLUME_DATA)).over(msisdn_2M))
        .withColumn(
            "temp_VOLUME_TRAFFIC_DATA_1M",
            F.sum(F.col(col_VOLUME_DATA)).over(msisdn_1M))
        .withColumn(
            "AVG_VOLUME_TRAFFIC_DATA_3M",
            F.col("temp_VOLUME_TRAFFIC_DATA_3M")/90)
        .withColumn(
            "AVG_VOLUME_TRAFFIC_DATA_2M",
            F.col("temp_VOLUME_TRAFFIC_DATA_2M")/60) 
        .withColumn(
            "AVG_VOLUME_TRAFFIC_DATA_1M",
            F.col("temp_VOLUME_TRAFFIC_DATA_1M")/30)
        .withColumn(
            "EVOL_AVG_VOLUME_TRAFFIC_DATA_2M-vs-3M",
            F.col("AVG_VOLUME_TRAFFIC_DATA_2M") - F.col("AVG_VOLUME_TRAFFIC_DATA_3M"))
        .withColumn(
            "EVOL_AVG_VOLUME_TRAFFIC_DATA_1M-vs-2M",
            F.col("AVG_VOLUME_TRAFFIC_DATA_1M") - F.col("AVG_VOLUME_TRAFFIC_DATA_2M"))
       )
 
    return df

def create_features_count_days_without_data(col_VOLUME_DATA, df, msisdn_3M, msisdn_2M, msisdn_1M, threshold):
  
    df = (
        df.withColumn(
            "temp_IS_DAY_NO_TRAFFIC_DATA",
            F.when((F.col(col_VOLUME_DATA)<threshold) | (F.col(col_VOLUME_DATA).isNull()),F.lit(1)).otherwise(0))
        .withColumn(
            "temp_DAYS_NO_TRAFFIC_DATA_3M",
            F.sum(F.col("temp_IS_DAY_NO_TRAFFIC_DATA")).over(msisdn_3M))
        .withColumn(
            "temp_DAYS_NO_TRAFFIC_DATA_2M",
            F.sum(F.col("temp_IS_DAY_NO_TRAFFIC_DATA")).over(msisdn_2M))
        .withColumn(
            "temp_DAYS_NO_TRAFFIC_DATA_1M",
            F.sum(F.col("temp_IS_DAY_NO_TRAFFIC_DATA")).over(msisdn_1M))
        .withColumn(
            "AVG_NO_TRAFFIC_DATA_3M",
            F.col("temp_DAYS_NO_TRAFFIC_DATA_3M")/90)
        .withColumn(
            "AVG_NO_TRAFFIC_DATA_2M",
            F.col("temp_DAYS_NO_TRAFFIC_DATA_2M")/60)
        .withColumn(
            "AVG_NO_TRAFFIC_DATA_1M",
            F.col("temp_DAYS_NO_TRAFFIC_DATA_1M")/30)
        .withColumn(
            "EVOL_AVG_DAYS_NO_TRAFFIC_DATA_2M-vs-3M",
            F.col("AVG_NO_TRAFFIC_DATA_2M")-F.col("AVG_NO_TRAFFIC_DATA_3M"))
        .withColumn(
            "EVOL_AVG_DAYS_NO_TRAFFIC_DATA_1M-vs-2M",
            F.col("AVG_NO_TRAFFIC_DATA_1M")-F.col("AVG_NO_TRAFFIC_DATA_2M"))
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

def create_features_count_consec_days_without_data(col_MSISDN, col_DATE, df, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1):
  
    df = (
        df.withColumn(
            "temp_start_streak",
            F.when(col("temp_IS_DAY_NO_TRAFFIC_DATA") != F.lead("temp_IS_DAY_NO_TRAFFIC_DATA", -1).over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)), 1).otherwise(0))
        .withColumn(
            "temp_streak_id",
            F.sum("temp_start_streak").over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)))
        .withColumn(
            "temp_streak_counter",
            F.row_number().over(Window.partitionBy([c for c in [col_MSISDN, "temp_streak_id"]]).orderBy(col_DATE)))
        .withColumn(
             "temp_streak_counter_0",
             F.col("temp_streak_counter")*F.col("temp_IS_DAY_NO_TRAFFIC_DATA"))
        .withColumn(
             "MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-3",
             F.max("temp_streak_counter_0").over(msisdn_Mminus3))
        .withColumn(
             "MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2",
             F.max("temp_streak_counter_0").over(msisdn_Mminus2))
        .withColumn(
             "MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1",
             F.max("temp_streak_counter_0").over(msisdn_Mminus1))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2_vs_M-3",
            F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-3"))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1_vs_M-2",
            F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1")-F.col("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2"))
        )
  
    return df

# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(agent_table,table_name,interval_preproc,col_MSISDN_ini, col_DATE_ini, col_VOLUME_DATA, col_MSISDN, col_DATE, threshold,
         source_table_name):
    
    msisdn_3M = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 0)
    msisdn_2M = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 0)
    msisdn_1M = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
    msisdn_Mminus3 = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 60)
    msisdn_Mminus2 = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 30)
    msisdn_Mminus1 = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)

    # ADD TO AUTOMATE EASILY - COMMENT ALL UNUSED SAVING
    # Find preprocessing path according to interval_preproc duration
    agent_table.preprocessing_interval_path_table(agent_table.extraction_date,interval_preproc,table_name)
    #TODO add /*.parquet to function 
    paths_prepropc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['preprocessing']]
    # read dataframe with according paths
    df = spark.read.parquet(*paths_prepropc_data)   
    
    # input_path = generate_preproc_path_ini(source_table_name, step="final")
    # df = spark.read.parquet(input_path)
    df = rename_msisdn_date_columns(df, col_MSISDN_ini, col_DATE_ini, col_MSISDN, col_DATE)
    df = create_features_volume_data(col_VOLUME_DATA, df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing traffic_data_features_0 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=0)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")
    
    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=0))
    df = create_features_count_days_without_data(col_VOLUME_DATA, df, msisdn_3M, msisdn_2M, msisdn_1M, threshold)
    # print("   writing traffic_data_features_1 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=1)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")
    
    # input_path_msisdn_base = generate_preproc_path_ini(source_table_name="msisdn_base", step="final")
    input_path_msisdn_base = agent_table.TABLE_DICT['msisdn_base']['preprocessing']
    df_ACTIV_date = df_activation_date(input_path_msisdn_base, spark)
    
    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=1))
    
    df = add_activation_date(df, df_ACTIV_date)
    df = keep_only_rows_after_activation_date(df, col_DATE)
    df = create_features_count_consec_days_without_data(col_MSISDN, col_DATE, df, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)
    initial_cols_to_drop = initial_cols_to_drop_by_table[source_table_name]
    df = drop_temp_cols(df, initial_cols_to_drop)
    # print("   writing traffic_data_features_final ...")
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

# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~        
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")
    
    agent_table = Table_nba_nbo()

    interval_preproc = 100

    table_name = 'traffic_data'
    
    print('traffic_data_features.py launched!')
    main(agent_table,table_name,interval_preproc,
        col_MSISDN_ini = 'msisdn',
         col_DATE_ini = 'date',
         col_VOLUME_DATA = 'volume_data',
         col_MSISDN = 'msisdn',
         col_DATE = 'date',
         threshold = 0.001,
         source_table_name = 'traffic_data')