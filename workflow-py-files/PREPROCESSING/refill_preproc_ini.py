# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *

# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def convert_and_save_refill_to_spark_with_schema(input_paths, cols_int_refill_ini,
                                                 source_table_name):
    
    list_df = []
    
    for input_path in input_paths:
        df_i = pd.read_csv(input_path, sep="|", encoding="latin1")
        list_df.append(df_i)
    
    df = pd.concat(list_df, axis=0, ignore_index=True)
    
    for col in cols_int_refill_ini:
        df[col] = df[col].apply(np.int64)

    mySchema = StructType(
        [StructField("msisdn", LongType(), True),
            StructField("refill_date", StringType(), True),
            StructField("channel2", StringType(), True),
            StructField("refill_type", StringType(), True),
            StructField("segment1", StringType(), True),
            StructField("segment2", StringType(), True),
            StructField("rate_plan", StringType(), True),
            StructField("refill_amount", LongType(), True)])
    
    df = spark.createDataFrame(df, schema=mySchema)
    
    output_path = generate_preproc_path_ini(source_table_name, step=0)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
  
def add_correct_date_column(df):
    
    df = df.withColumn("date", F.to_date(F.col("refill_date"), "dd-MM-yyyy")).drop(F.col("refill_date"))
        
    return df

def groupby_msisdn_date(df):
    
    cols_to_drop = ['channel2', 'refill_type', 'segment1', 'segment2', 'rate_plan']
    df = df.drop(*cols_to_drop)

    df_grouped = df.groupBy("msisdn", "refill_date").agg(F.sum("refill_amount")).withColumnRenamed("sum(refill_amount)", "refill_amount")
    
    return df_grouped  

def convert_to_base(df):
    
    print("Creating base_df that has all the combinations between msisdn in df and dates between begin_date and end_date ...")
    msisdn_df = df.select('msisdn').distinct()
    min_date = df.agg({'date': 'min'}).collect()[0]["min(date)"]
    max_date = df.agg({'date': 'max'}).collect()[0]["max(date)"] + datetime.timedelta(days = 1)
    date_df = generate_series_dates_between(min_date, max_date, 60 * 60 * 24, "date", spark)
    base_df = msisdn_df.crossJoin(date_df)
    
    print("Joining df to base_df (base_df is the left table) ...")
    df = df.withColumn("msisdn_bis", F.col("msisdn")).withColumn("date_bis", F.col("date")).drop(F.col("msisdn")).drop(F.col("date"))
    conditions = [(base_df.msisdn == df.msisdn_bis) &
                (base_df.date == df.date_bis)
                ]
    df = base_df.join(df,
                    on=conditions,
                    how="left")\
                    .drop(F.col("msisdn_bis"))\
                    .drop(F.col("date_bis"))\
                    .sort(["msisdn", "date"], ascending=True)
    
    return df
        
# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(input_paths_refill_ini, cols_int_refill_ini, source_table_name):
    
    # 0. CONVERTING TO PYSPARK
    print("0. CONVERTING TO PYSPARK ~~~~~~")
    convert_and_save_refill_to_spark_with_schema(input_paths_refill_ini, cols_int_refill_ini,
                                                 source_table_name)
    
    # 1. GROUPING BY MSISDN/DATE
    print("1. GROUPING BY MSISDN/DATE ~~~~~~")
    df = spark.read.parquet(generate_preproc_path_ini(source_table_name, step=0))
    df = groupby_msisdn_date(df)
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=1)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
        
    # 1. ADDING CORRECTLY FORMATED DATE COLUMN
    print("2. ADDING CORRECTLY FORMATED DATE COLUMN ~~~~~~")
    df = spark.read.parquet(generate_preproc_path_ini(source_table_name, step=1))
    df = add_correct_date_column(df)
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=2)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
    # 2. CONVERTING TO BASE FORMAT
    print("3. CONVERTING TO BASE FORMAT ~~~~~~")
    df = spark.read.parquet(generate_preproc_path_ini(source_table_name, step=2))
    df = convert_to_base(df)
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

    print('refill_preproc_ini.py launched!') 
    main(input_paths_refill_ini, cols_int_refill_ini, source_table_name="refill")