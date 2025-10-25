# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *

# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def join_trafic_voice_in_out(df_in, df_out):
    
    df_in = df_in.drop(F.col('ACTIV_date'))
    df_out = df_out.drop(F.col('ACTIV_date'))
    
    df_in = (
        df_in.withColumnRenamed("msisdn", "msisdn_in")
        .withColumnRenamed("date", "date_in")
        .withColumnRenamed("year", "year_in")
        .withColumnRenamed("month", "month_in")
        .withColumnRenamed("day", "day_in")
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
        .withColumn("year",
                    F.when(F.col("year").isNull(), F.col("year_in")).otherwise(F.col("year")))
        .withColumn("month",
                    F.when(F.col("month").isNull(), F.col("month_in")).otherwise(F.col("month")))
        .withColumn("day",
                    F.when(F.col("day").isNull(), F.col("day_in")).otherwise(F.col("day")))       
        .drop(df_in.msisdn_in)
        .drop(df_in.date_in)
        .drop(df_in.year_in)
        .drop(df_in.month_in)
        .drop(df_in.day_in)
    )
    
    return df

# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(source_table_name_voice_in, source_table_name_voice_out,
         source_table_name_voice_in_out):
    
    input_path_voice_in = generate_feature_eng_path_ini(source_table_name = source_table_name_voice_in,
                                                        step = "final")
    input_path_voice_out = generate_feature_eng_path_ini(source_table_name = source_table_name_voice_out,
                                                         step = "final")
    
    print("reading traffic_voice_in_features ...")
    df_in = spark.read.parquet(input_path_voice_in)
    
    print("reading traffic_voice_out_features ...")
    df_out = spark.read.parquet(input_path_voice_out)
    
    print("joining tables ...")
    df = join_trafic_voice_in_out(df_in, df_out)
    
    print("saving joined table ...")
    if "year" not in df.columns:
        df = df.withColumn("year", F.year("date"))
    if "month" not in df.columns:
        df = df.withColumn("month", F.month("date"))
    if "day" not in df.columns:            
        df = df.withColumn("day", F.dayofmonth("date"))   
    output_path = generate_preproc_path_ini(source_table_name = source_table_name_voice_in_out,
                                            step = "final")
    df.write.format("parquet").mode("overwrite").partitionBy("year", "month", "day").option("path", output_path).save()
    print("      done.")
    
    print("DONE!")

# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~    
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")

    print('join_traffic_voice_in_out.py launched!')
    main(source_table_name_voice_in = "traffic_voice_in",
         source_table_name_voice_out = "traffic_voice_out",
         source_table_name_voice_in_out = "traffic_voice_in_out")