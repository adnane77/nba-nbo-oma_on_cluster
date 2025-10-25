# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *

# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def convert_and_save_traffic_data_to_spark_with_schema(input_paths,
                                                       cols_int_traffic_data_ini,
                                                       source_table_name):
    
    for x in range(len(input_paths)):
        
        print(f"   path {x+1} over {len(input_paths)} ...")
        input_path = input_paths[x]
        
        i=0
        
        for chunk in pd.read_csv(input_path,
                                 header=0, sep="|", encoding="latin1",
                                 chunksize=10000000, iterator=True, low_memory=False):
            
            i=i+1
            print("      chunk", i, "...")
            
            chunk = chunk.fillna(0) # Guideline from OMA to deal with NaNs
            
            for col in cols_int_traffic_data_ini:
                chunk[col] = chunk[col].apply(np.int64)

            mySchema = StructType(
                [StructField("msisdn", LongType(), True),
                StructField("day", StringType(), True),
                StructField("volume_data", DoubleType(), True)])
                
            df = spark.createDataFrame(chunk, schema=mySchema)
                
            output_path = generate_parquet_path_post_chunks_ini(x, i, source_table_name)
            df.write.format("parquet").mode("overwrite").option("path", output_path).save()

def add_correct_date_column(df):
    
    df = df.withColumn("date", F.to_date(F.col("day"), "dd-MM-yyyy")).drop(F.col("day"))
        
    return df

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
def main(list_months_traffic_data_ini_1, list_paths_traffic_data_ini_2, cols_int_traffic_data_ini,
         source_table_name):
    
    # 0. CONVERTING TO PYSPARK
    print("0. CONVERTING TO PYSPARK ~~~~~~")
    input_paths = generate_input_paths_traffic_data_ini(list_months_traffic_data_ini_1,
                                                        list_paths_traffic_data_ini_2)
    convert_and_save_traffic_data_to_spark_with_schema(input_paths,
                                                       cols_int_traffic_data_ini,
                                                       source_table_name)
        
    # 1. ADDING CORRECTLY FORMATED DATE COLUMN
    print("1. ADDING CORRECTLY FORMATED DATE COLUMN ~~~~~~")
    input_path = generate_preproc_path_ini(source_table_name, step=0)
    df = spark.read.option("header","true").option("recursiveFileLookup","true").parquet(input_path)
    df = add_correct_date_column(df)
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=1)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
    # 2. CONVERTING TO BASE FORMAT
    print("1. CONVERTING TO BASE FORMAT ~~~~~~")
    df = spark.read.parquet(generate_preproc_path_ini(source_table_name, step=1))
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

    print('traffic_data_preproc_ini.py launched!') 
    main(list_months_traffic_data_ini_1, list_paths_traffic_data_ini_2, cols_int_traffic_data_ini,
         source_table_name = "traffic_data")