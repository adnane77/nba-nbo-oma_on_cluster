# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *

# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def convert_and_save_sc_complement_to_spark_with_schema(input_path, cols_int_sc_complement_ini,
                                                        source_table_name):
    
    df = pd.read_csv(input_path, sep="|", encoding='latin1')
    
    df = df[~df['code_plan'].str.contains('[A-Za-z]', na=False)] # excluding non-valid code plans
    
    for col in cols_int_sc_complement_ini:
        df[col] = df[col].apply(np.int64)

    mySchema = StructType(
        [StructField("msisdn", LongType(), True),
            StructField("code_plan", LongType(), True),
            StructField("plan_tarifaire", StringType(), True),
            StructField("mode_paiement", StringType(), True)])
    
    df = spark.createDataFrame(df, schema=mySchema)
    
    output_path = generate_preproc_path_ini(source_table_name, step=0)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()

def convert_to_base_wo_date(df, min_date, max_date):
    
    print("Creating base_df that has all the combinations between msisdn in df and dates between begin_date and end_date ...")
    msisdn_df = df.select('msisdn').distinct()
    max_date = max_date + datetime.timedelta(days = 1)
    date_df = generate_series_dates_between(min_date, max_date, 60 * 60 * 24, "date", spark)
    base_df = msisdn_df.crossJoin(date_df)
    
    print("Joining df to base_df (base_df is the left table) ...")
    df = df.withColumn("msisdn_bis", F.col("msisdn")).drop(F.col("msisdn"))
    conditions = [(base_df.msisdn == df.msisdn_bis)]
    df = (
        base_df.join(df, on=conditions, how="left")
        .drop(F.col("msisdn_bis"))
        .drop(F.col("date_bis"))
        .sort(["msisdn", "date"], ascending=True)
    )
    
    return df
        
# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(input_path_sc_complement_ini, cols_int_sc_complement_ini, source_table_name,
         min_date, max_date):
    
    # 0. CONVERTING TO PYSPARK
    print("0. CONVERTING TO PYSPARK ~~~~~~")
    convert_and_save_sc_complement_to_spark_with_schema(input_path_sc_complement_ini,
                                                        cols_int_sc_complement_ini,
                                                        source_table_name)

    # 1. CONVERTING TO BASE FORMAT
    df = spark.read.parquet(generate_preproc_path_ini(source_table_name, step=0))
    df = convert_to_base_wo_date(df, min_date, max_date)
    print("Saving to parquet ...")
    if "year" not in df.columns:
        df = df.withColumn("year", F.year("date"))
    if "month" not in df.columns:
        df = df.withColumn("month", F.month("date"))
    if "day" not in df.columns:            
        df = df.withColumn("day", F.dayofmonth("date"))   
    output_path = generate_preproc_path_ini(source_table_name, step="final")
    df.write.format("parquet").mode("overwrite").partitionBy("year", "month", "day").option("path", output_path).save()
    
    print("DONE!")

# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~    
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")

    print('sc_complement_preproc_ini.py launched!') 
    main(input_path_sc_complement_ini, cols_int_sc_complement_ini,
         source_table_name = "sc_complement",
         min_date = datetime.datetime.strptime('2021-07-01', "%Y-%m-%d"),
         max_date = datetime.datetime.strptime('2022-11-21', "%Y-%m-%d"))