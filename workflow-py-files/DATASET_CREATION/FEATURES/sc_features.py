# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *
from conf_class import Table_nba_nbo
# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def get_info_from_offer_dict(df, sc_dict):
    
    df = (
        df.join(sc_dict, on=[(df.origin_code == sc_dict.plan_code)], how='left')
        .withColumnRenamed("voice_hours", "origin_voice_hours")
        .withColumnRenamed("data_gb", "origin_data_gb")
        .withColumnRenamed("amount_ttc", "origin_amount_ttc")
        .drop(sc_dict.plan_code)
        .drop(sc_dict.plan_name)
        .join(sc_dict, on=[(df.new_code == sc_dict.plan_code)], how='left')
        .withColumnRenamed("voice_hours", "new_voice_hours")
        .withColumnRenamed("data_gb", "new_data_gb")
        .withColumnRenamed("amount_ttc", "new_amount_ttc")
        .drop(sc_dict.plan_code)
        .drop(sc_dict.plan_name)
        .join(sc_dict, on=[(df.plan_code == sc_dict.plan_code)], how='left')
        .drop(sc_dict.plan_code)
        .drop(sc_dict.plan_name)
)
    
    return df

def create_features_sc_change_count_general(df, msisdn_3M, msisdn_2M, msisdn_1M):

    df = (
        df.fillna(0, subset="is_day_sc_change")
        .withColumn(
            "COUNT_SC_CHANGE_3M",
            F.sum(F.col("is_day_sc_change")).over(msisdn_3M))
        .withColumn(
            "COUNT_SC_CHANGE_2M",
            F.sum(F.col("is_day_sc_change")).over(msisdn_2M))
        .withColumn(
            "COUNT_SC_CHANGE_1M",
            F.sum(F.col("is_day_sc_change")).over(msisdn_1M))
    )
    
    return df

def create_features_sc_change_count_voice(df, msisdn_3M, msisdn_2M, msisdn_1M):
    
    df = ( 
        df.withColumn(
            "temp_IS_UPGRADE_VOICE",
            F.when(F.col("new_voice_hours")-F.col("origin_voice_hours")>0, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_IS_DOWNGRADE_VOICE",
            F.when(F.col("new_voice_hours")-F.col("origin_voice_hours")<0, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_IS_STABLE_VOICE",
            F.when(F.col("new_voice_hours")-F.col("origin_voice_hours")==0, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "COUNT_UPGRADE_VOICE_3M",
            F.sum(F.col("temp_IS_UPGRADE_VOICE")).over(msisdn_3M))
        .withColumn(
            "COUNT_UPGRADE_VOICE_2M",
            F.sum(F.col("temp_IS_UPGRADE_VOICE")).over(msisdn_2M))
        .withColumn(
            "COUNT_UPGRADE_VOICE_1M",
            F.sum(F.col("temp_IS_UPGRADE_VOICE")).over(msisdn_1M))
        .withColumn(
            "COUNT_DOWNGRADE_VOICE_3M",
            F.sum(F.col("temp_IS_DOWNGRADE_VOICE")).over(msisdn_3M))
        .withColumn(
            "COUNT_DOWNGRADE_VOICE_2M",
            F.sum(F.col("temp_IS_DOWNGRADE_VOICE")).over(msisdn_2M))
        .withColumn(
            "COUNT_DOWNGRADE_VOICE_1M",
            F.sum(F.col("temp_IS_DOWNGRADE_VOICE")).over(msisdn_1M))
        .withColumn(
            "COUNT_STABLE_VOICE_3M",
            F.sum(F.col("temp_IS_STABLE_VOICE")).over(msisdn_3M))
        .withColumn(
            "COUNT_STABLE_VOICE_2M",
            F.sum(F.col("temp_IS_STABLE_VOICE")).over(msisdn_2M))
        .withColumn(
            "COUNT_STABLE_VOICE_1M",
            F.sum(F.col("temp_IS_STABLE_VOICE")).over(msisdn_1M))
    )
    
    return df

def create_features_sc_change_count_data(df, msisdn_3M, msisdn_2M, msisdn_1M):
        
    df = ( 
        df.withColumn(
            "temp_IS_UPGRADE_DATA",
            F.when(F.col("new_data_gb")-F.col("origin_data_gb")>0, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_IS_DOWNGRADE_DATA",
            F.when(F.col("new_data_gb")-F.col("origin_data_gb")<0, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_IS_STABLE_DATA",
            F.when(F.col("new_data_gb")-F.col("origin_data_gb")==0, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "COUNT_UPGRADE_DATA_3M",
            F.sum(F.col("temp_IS_UPGRADE_DATA")).over(msisdn_3M))
        .withColumn(
            "COUNT_UPGRADE_DATA_2M",
            F.sum(F.col("temp_IS_UPGRADE_DATA")).over(msisdn_2M))
        .withColumn(
            "COUNT_UPGRADE_DATA_1M",
            F.sum(F.col("temp_IS_UPGRADE_DATA")).over(msisdn_1M))
        .withColumn(
            "COUNT_DOWNGRADE_DATA_3M",
            F.sum(F.col("temp_IS_DOWNGRADE_DATA")).over(msisdn_3M))
        .withColumn(
            "COUNT_DOWNGRADE_DATA_2M",
            F.sum(F.col("temp_IS_DOWNGRADE_DATA")).over(msisdn_2M))
        .withColumn(
            "COUNT_DOWNGRADE_DATA_1M",
            F.sum(F.col("temp_IS_DOWNGRADE_DATA")).over(msisdn_1M))
        .withColumn(
            "COUNT_STABLE_DATA_3M",
            F.sum(F.col("temp_IS_STABLE_DATA")).over(msisdn_3M))
        .withColumn(
            "COUNT_STABLE_DATA_2M",
            F.sum(F.col("temp_IS_STABLE_DATA")).over(msisdn_2M))
        .withColumn(
            "COUNT_STABLE_DATA_1M",
            F.sum(F.col("temp_IS_STABLE_DATA")).over(msisdn_1M))
    )
    
    return df

def create_features_sc_change_count_price(df, msisdn_3M, msisdn_2M, msisdn_1M):

    df = ( 
        df.withColumn(
            "temp_IS_UPGRADE_PRICE",
            F.when(F.col("new_amount_ttc")-F.col("origin_amount_ttc")>0, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_IS_DOWNGRADE_PRICE",
            F.when(F.col("new_amount_ttc")-F.col("origin_amount_ttc")<0, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "temp_IS_STABLE_PRICE",
            F.when(F.col("new_amount_ttc")-F.col("origin_amount_ttc")==0, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "COUNT_UPGRADE_PRICE_3M",
            F.sum(F.col("temp_IS_UPGRADE_PRICE")).over(msisdn_3M))
        .withColumn(
            "COUNT_UPGRADE_PRICE_2M",
            F.sum(F.col("temp_IS_UPGRADE_PRICE")).over(msisdn_2M))
        .withColumn(
            "COUNT_UPGRADE_PRICE_1M",
            F.sum(F.col("temp_IS_UPGRADE_PRICE")).over(msisdn_1M))
        .withColumn(
            "COUNT_DOWNGRADE_PRICE_3M",
            F.sum(F.col("temp_IS_DOWNGRADE_PRICE")).over(msisdn_3M))
        .withColumn(
            "COUNT_DOWNGRADE_PRICE_2M",
            F.sum(F.col("temp_IS_DOWNGRADE_PRICE")).over(msisdn_2M))
        .withColumn(
            "COUNT_DOWNGRADE_PRICE_1M",
            F.sum(F.col("temp_IS_DOWNGRADE_PRICE")).over(msisdn_1M))
        .withColumn(
            "COUNT_STABLE_PRICE_3M",
            F.sum(F.col("temp_IS_STABLE_PRICE")).over(msisdn_3M))
        .withColumn(
            "COUNT_STABLE_PRICE_2M",
            F.sum(F.col("temp_IS_STABLE_PRICE")).over(msisdn_2M))
        .withColumn(
            "COUNT_STABLE_PRICE_1M",
            F.sum(F.col("temp_IS_STABLE_PRICE")).over(msisdn_1M))    
    )
    
    return df

def create_features_sc_change_evol_voice(df, msisdn_3M, msisdn_2M, msisdn_1M):
       
    df = (
        df.withColumn(
            "temp_DELTA_VOICE",
            F.col("new_voice_hours") - F.col("origin_voice_hours"))
        .withColumn(
            "DELTA_VOICE_3M",
            F.sum(F.col("temp_DELTA_VOICE")).over(msisdn_3M))
        .withColumn(
            "DELTA_VOICE_2M",
            F.sum(F.col("temp_DELTA_VOICE")).over(msisdn_2M))
        .withColumn(
            "DELTA_VOICE_1M",
            F.sum(F.col("temp_DELTA_VOICE")).over(msisdn_1M))
    )
    
    return df

def create_features_sc_change_evol_data(df, msisdn_3M, msisdn_2M, msisdn_1M):
    
    df = (
        df.withColumn(        
            "temp_DELTA_DATA",
            F.col("new_data_gb") - F.col("origin_data_gb"))
        .withColumn(
            "DELTA_DATA_3M",
            F.sum(F.col("temp_DELTA_DATA")).over(msisdn_3M))
        .withColumn(
            "DELTA_DATA_2M",
            F.sum(F.col("temp_DELTA_DATA")).over(msisdn_2M))
        .withColumn(
            "DELTA_DATA_1M",
            F.sum(F.col("temp_DELTA_DATA")).over(msisdn_1M))
    )
    
    return df

def create_features_sc_change_evol_price(df, msisdn_3M, msisdn_2M, msisdn_1M):
      
    df = (
        df.withColumn( 
            "temp_DELTA_PRICE",
            F.col("new_amount_ttc") - F.col("origin_amount_ttc"))
        .withColumn(
            "DELTA_PRICE_3M",
            F.sum(F.col("temp_DELTA_PRICE")).over(msisdn_3M))
        .withColumn(
            "DELTA_PRICE_2M",
            F.sum(F.col("temp_DELTA_PRICE")).over(msisdn_2M))
        .withColumn(
            "DELTA_PRICE_1M",
            F.sum(F.col("temp_DELTA_PRICE")).over(msisdn_1M))
    )
    
    return df

def create_features_sc_change_latest(df, col_MSISDN, col_DATE, msisdn_3M):
    
    w = Window().partitionBy(F.col(col_MSISDN), F.col("temp_id_sc_change")).orderBy(F.col(col_DATE))
    
    df = (
        df.withColumn( 
            "temp_id_sc_change",
            F.sum(F.col("is_day_sc_change")).over(Window().partitionBy(F.col(col_MSISDN)).orderBy(F.col(col_DATE))))
        .withColumn(
            "RECENCY_LATEST_SC_CHANGE_3M",
            F.when((F.sum(F.col("is_day_sc_change")).over(msisdn_3M)==0), None).otherwise(F.count(F.col("temp_id_sc_change")).over(w)))
        .withColumn(
            "DELTA_VOICE_LATEST_SC_CHANGE_3M",
            F.sum(F.col("temp_DELTA_VOICE")).over(w))
        .withColumn(
            "DELTA_DATA_LATEST_SC_CHANGE_3M",
            F.sum(F.col("temp_DELTA_DATA")).over(w))
        .withColumn(
            "DELTA_PRICE_LATEST_SC_CHANGE_3M",
            F.sum(F.col("temp_DELTA_PRICE")).over(w))
    )
    
    return df

# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(agent_table,table_name,interval_preproc,offer_dict_path, source_table_name, col_MSISDN, col_DATE):

    msisdn_3M = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 0)
    msisdn_2M = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 0)
    msisdn_1M = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
    
    sc_dict = pd.read_csv(offer_dict_path, sep=";", encoding='utf-8-sig')
    sc_dict = spark.createDataFrame(sc_dict)

    # ADD TO AUTOMATE EASILY - COMMENT ALL UNUSED SAVING
    # Find preprocessing path according to interval_preproc duration
    agent_table.preprocessing_interval_path_table(agent_table.extraction_date,interval_preproc,table_name)
    #TODO add /*.parquet to function 
    paths_prepropc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['preprocessing']]
    # read dataframe with according paths
    df = spark.read.parquet(*paths_prepropc_data)   

    # input_path_sc = generate_preproc_path_ini(source_table_name, step="final")
    # df = spark.read.parquet(input_path_sc)
    df = get_info_from_offer_dict(df, sc_dict)
    # print("   writing sc_features_0 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=0)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")
    
    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=0))
    df = create_features_sc_change_count_general(df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing sc_features_1 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=1)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")
    
    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=1))
    df = create_features_sc_change_count_voice(df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing sc_features_2 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=2)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")

    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=2))
    df = create_features_sc_change_count_data(df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing sc_features_3 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=3)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")

    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=3))
    df = create_features_sc_change_count_price(df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing sc_features_4 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=4)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")

    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=4))
    df = create_features_sc_change_evol_voice(df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing sc_features_5 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=5)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")
    
    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=5))
    df = create_features_sc_change_evol_data(df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing sc_features_6 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=6)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")
    
    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=6))
    df = create_features_sc_change_evol_price(df, msisdn_3M, msisdn_2M, msisdn_1M)
    # print("   writing sc_features_7 ...")
    # output_path = generate_feature_eng_path_ini(source_table_name, step=7)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    # print("      done.")

    # df = spark.read.parquet(generate_feature_eng_path_ini(source_table_name, step=7))
    df = create_features_sc_change_latest(df, col_MSISDN, col_DATE, msisdn_3M)
    initial_cols_to_drop = initial_cols_to_drop_by_table[source_table_name]
    df = drop_temp_cols(df, initial_cols_to_drop)
    # print("   writing sc_features_final ...")
    # if "year" not in df.columns:
    #     df = df.withColumn( "year", F.year("date"))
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

    table_name = 'sc_merge'
    
    print('sc_features.py launched!')
    main(agent_table,table_name,interval_preproc,
        offer_dict_path,
         source_table_name = "sc_merge",
         col_MSISDN = "msisdn",
         col_DATE = "date")