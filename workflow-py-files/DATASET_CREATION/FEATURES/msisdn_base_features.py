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

def create_features_msisdn_base_1(df, col_DATE, msisdn_3M, w, w1, w2):

    df = (
        df.withColumn(
            "TENURE",
            F.datediff(F.col(col_DATE), F.col("ACTIV_date")))
        .withColumn(
            "temp_IS_SUSP_S01",
            F.when(F.col("status")=="SUSP_S01", F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_ID_SUSP",
            F.sum(F.col("BECOMES_SUSP_S01")).over(w))
        .withColumn(
            "DAYS_SINCE_LAST_SUSP_S01_3M",
            F.when(F.sum(F.col("BECOMES_SUSP_S01")).over(msisdn_3M) == 0, None).otherwise(F.count(F.col("temp_ID_SUSP")).over(w1)))
        .withColumn(
            "temp_BECOMES_REHAB_S01",
            F.when((F.col("start_streak") == 1) & (F.col("status") == "REHAB_S01"), F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_ID_REHAB",
            F.sum(F.col("temp_BECOMES_REHAB_S01")).over(w))
        .withColumn(
            "DAYS_SINCE_LAST_REHAB_S01_3M",
            F.when(F.sum(F.col("temp_BECOMES_REHAB_S01")).over(msisdn_3M) == 0, None).otherwise(F.count(F.col("temp_ID_REHAB")).over(w2)))
        )
    
    return df

def create_features_msisdn_base_2(df, msisdn_3M, msisdn_2M, msisdn_1M):

    df = (
        df.withColumn(
            "COUNT_SUSP_S01_3M",
            F.sum(F.col("BECOMES_SUSP_S01")).over(msisdn_3M))
        .withColumn(
            "temp_COUNT_DAYS_OF_SUSP_S01_3M",
            F.sum(F.col("temp_IS_SUSP_S01")).over(msisdn_3M))
        .withColumn(
            "temp_COUNT_DAYS_OF_SUSP_S01_2M",
            F.sum(F.col("temp_IS_SUSP_S01")).over(msisdn_2M))
        .withColumn(
            "temp_COUNT_DAYS_OF_SUSP_S01_1M",
            F.sum(F.col("temp_IS_SUSP_S01")).over(msisdn_1M))
        .withColumn(
            "AVG_DAYS_OF_SUSP_S01_3M",
            F.col("temp_COUNT_DAYS_OF_SUSP_S01_3M")/90)
        .withColumn(
            "AVG_DAYS_OF_SUSP_S01_2M",
            F.col("temp_COUNT_DAYS_OF_SUSP_S01_2M")/60)
        .withColumn(
            "AVG_DAYS_OF_SUSP_S01_1M",
            F.col("temp_COUNT_DAYS_OF_SUSP_S01_1M")/30)
        .withColumn(
            "EVOL_AVG_DAYS_OF_SUSP_S01_2M-vs-3M",
            F.col("AVG_DAYS_OF_SUSP_S01_2M") - F.col("AVG_DAYS_OF_SUSP_S01_3M"))
        .withColumn(
            "EVOL_AVG_DAYS_OF_SUSP_S01_1M-vs-2M",
            F.col("AVG_DAYS_OF_SUSP_S01_1M") - F.col("AVG_DAYS_OF_SUSP_S01_2M"))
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
    
def create_features_msisdn_base_3(df, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1, w, w3):

    df = (
        df.withColumn(
            "temp_IS_SUSP_S01_D-1",
            F.lag(F.col("temp_IS_SUSP_S01"),1).over(w).cast('int'))
        .withColumn(
            "temp_CUM_SUM_DAY_SUSP_S01_D-1",
            F.sum(1 - F.col("temp_IS_SUSP_S01_D-1")).over(w))
        .withColumn(
            "temp_CONSEC_DAYS_SUSP_S01",
            -1 + F.count("temp_CUM_SUM_DAY_SUSP_S01_D-1").over(w3))
        .withColumn(
            "temp_CONSEC_DAYS_SUSP_S01",
            F.when(F.col("temp_CONSEC_DAYS_SUSP_S01")<0,F.lit(0)).otherwise(F.col("temp_CONSEC_DAYS_SUSP_S01")))
        .withColumn(
            "MAX_CONSEC_DAYS_SUSP_S01_M-3",
            F.max(F.col("temp_CONSEC_DAYS_SUSP_S01")).over(msisdn_Mminus3))
        .withColumn(
            "MAX_CONSEC_DAYS_SUSP_S01_M-2",
            F.max(F.col("temp_CONSEC_DAYS_SUSP_S01")).over(msisdn_Mminus2))
        .withColumn(
            "MAX_CONSEC_DAYS_SUSP_S01_M-1",
            F.max(F.col("temp_CONSEC_DAYS_SUSP_S01")).over(msisdn_Mminus1))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_SUSP_S01_M-2_vs_M-3", 
            F.col("MAX_CONSEC_DAYS_SUSP_S01_M-2") - F.col("MAX_CONSEC_DAYS_SUSP_S01_M-3"))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_SUSP_S01_M-1_vs_M-2", 
            F.col("MAX_CONSEC_DAYS_SUSP_S01_M-1") - F.col("MAX_CONSEC_DAYS_SUSP_S01_M-2"))
        )
        
    return df

# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(agent_table,table_name,interval_preproc,col_MSISDN, col_DATE, source_table_name):
    
    msisdn_3M = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 0)
    msisdn_2M = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 0)
    msisdn_1M = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
    msisdn_Mminus3 = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 60)
    msisdn_Mminus2 = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 30)
    msisdn_Mminus1 = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
    
    w = Window().partitionBy(F.col(col_MSISDN)).orderBy(F.col(col_DATE))
    
    days = lambda i: i * 86400
    w1 = Window().partitionBy(F.col(col_MSISDN), F.col("temp_ID_SUSP")).orderBy(F.col(col_DATE).cast("timestamp").cast("long")).rangeBetween(-days(90), -days(0))
    w2 = Window().partitionBy(F.col(col_MSISDN), F.col("temp_ID_REHAB")).orderBy(F.col(col_DATE).cast("timestamp").cast("long")).rangeBetween(-days(90), -days(0))
    w3 = Window().partitionBy(F.col(col_MSISDN),F.col("temp_CUM_SUM_DAY_SUSP_S01_D-1")).orderBy(F.col(col_DATE))

    # ADD TO AUTOMATE EASILY - COMMENT ALL UNUSED SAVING
    # Find preprocessing path according to interval_preproc duration
    agent_table.preprocessing_interval_path_table(agent_table.extraction_date,interval_preproc,table_name)
    #TODO add /*.parquet to function 
    paths_prepropc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['preprocessing']]
    # read dataframe with according paths
    df = spark.read.parquet(*paths_prepropc_data) 
    
    # input_path = generate_preproc_path_ini(source_table_name, step="/final")
    # df = spark.read.parquet(input_path)
    df = create_features_msisdn_base_1(df, col_DATE, msisdn_3M, w, w1, w2)
    print("   writing msisdn_base_features_0 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=0)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")

    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=0))
    df = create_features_msisdn_base_2(df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing msisdn_base_features_1 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=1)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")

    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=1))
    # df = keep_only_rows_after_activation_date(df, col_DATE)
    df = create_features_msisdn_base_3(df, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1, w, w3)
    initial_cols_to_drop = initial_cols_to_drop_by_table[source_table_name]
    df = drop_temp_cols(df, initial_cols_to_drop)
    # print("   writing /msisdn_base_features_final ...")
    # if "year" not in df.columns:
    #     df = df.withColumn("year", F.year("date"))
    # if "month" not in df.columns:
    #     df = df.withColumn("month", F.month("date"))
    # if "day" not in df.columns:            
    #     df = df.withColumn("day", F.dayofmonth("date"))   
    # output_path = generate_feature_eng_path_ini(source_table_name, step="/final")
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

    table_name = 'msisdn_base'

    print('msisdn_base_features.py launched!')
    main(agent_table,table_name,interval_preproc,
        col_MSISDN = 'msisdn',
         col_DATE = 'date',
         source_table_name = 'msisdn_base')
    
