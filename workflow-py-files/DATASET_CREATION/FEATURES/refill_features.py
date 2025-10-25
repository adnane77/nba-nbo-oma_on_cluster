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

def create_features_count_refill(df, col_REFILL_AMOUNT, msisdn_3M, msisdn_2M, msisdn_1M):
  
    df = (
        df.withColumn(
            "temp_IS_REFILL",
            F.when(~F.col(col_REFILL_AMOUNT).isNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_COUNT_REFILL_3M",
            F.sum(F.col("temp_IS_REFILL")).over(msisdn_3M))
        .withColumn(
            "temp_COUNT_REFILL_2M",
            F.sum(F.col("temp_IS_REFILL")).over(msisdn_2M))
        .withColumn(
            "temp_COUNT_REFILL_1M",
            F.sum(F.col("temp_IS_REFILL")).over(msisdn_1M))
        .withColumn(
            "AVG_COUNT_REFILL_3M",
            F.col("temp_COUNT_REFILL_3M")/90)
        .withColumn(
            "AVG_COUNT_REFILL_2M",
            F.col("temp_COUNT_REFILL_2M")/60)
        .withColumn(
            "AVG_COUNT_REFILL_1M",
            F.col("temp_COUNT_REFILL_1M")/30)
        .withColumn(
            "EVOL_AVG_REFILL_2M-vs-3M",
            F.col("AVG_COUNT_REFILL_2M") - F.col("AVG_COUNT_REFILL_3M"))
        .withColumn(
            "EVOL_AVG_REFILL_1M-vs-2M",
            F.col("AVG_COUNT_REFILL_1M") - F.col("AVG_COUNT_REFILL_2M"))
        )
    
    return df

def create_features_amount_refill(df, col_REFILL_AMOUNT, msisdn_3M, msisdn_2M, msisdn_1M):
  
    df = (
        df.withColumn(
            "temp_VOLUME_REFILL_3M",
            F.sum(F.col(col_REFILL_AMOUNT)).over(msisdn_3M))
        .withColumn(
            "temp_VOLUME_REFILL_2M",
            F.sum(F.col(col_REFILL_AMOUNT)).over(msisdn_2M))
        .withColumn(
            "temp_VOLUME_REFILL_1M",
            F.sum(F.col(col_REFILL_AMOUNT)).over(msisdn_1M))
        .withColumn(
            "AVG_VOLUME_REFILL_3M",
            F.col("temp_VOLUME_REFILL_3M")/F.col("temp_COUNT_REFILL_3M"))
        .withColumn(
            "AVG_VOLUME_REFILL_2M",
            F.col("temp_VOLUME_REFILL_2M")/F.col("temp_COUNT_REFILL_2M"))
        .withColumn(
            "AVG_VOLUME_REFILL_1M",
            F.col("temp_VOLUME_REFILL_1M")/F.col("temp_COUNT_REFILL_1M"))
        .withColumn(
            "EVOL_AVG_VOLUME_REFILL_2M-vs-3M",
            F.col("AVG_VOLUME_REFILL_2M") - F.col("AVG_VOLUME_REFILL_3M"))
        .withColumn(
            "EVOL_AVG_VOLUME_REFILL_1M-vs-2M",
            F.col("AVG_VOLUME_REFILL_1M") - F.col("AVG_VOLUME_REFILL_2M"))
        )
    
    return df

# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(agent_table,table_name,interval_preproc,col_MSISDN_ini, col_DATE_ini, col_REFILL_AMOUNT, col_MSISDN, col_DATE, source_table_name):
    
    msisdn_3M = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 0)
    msisdn_2M = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 0)
    msisdn_1M = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)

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
    df = create_features_count_refill(df, col_REFILL_AMOUNT, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing refill_features_0 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=0)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")
    
    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=0))
    df = create_features_amount_refill(df, col_REFILL_AMOUNT, msisdn_3M, msisdn_2M, msisdn_1M)
    initial_cols_to_drop = initial_cols_to_drop_by_table[source_table_name]
    df = drop_temp_cols(df, initial_cols_to_drop)
    # print("   writing refill_features_final ...")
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

    table_name = 'refill'
    
    print('trafic_data_features.py launched!')
    main(agent_table,table_name,interval_preproc,
        col_MSISDN_ini = 'msisdn',
         col_DATE_ini = 'refill_date',
         col_REFILL_AMOUNT = 'refill_amount',
         col_MSISDN = 'msisdn',
         col_DATE = 'date',
         source_table_name = "refill")