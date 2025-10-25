# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *

# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def convert_and_save_sc_change_to_spark_with_schema(input_paths, cols_int_sc_change_ini,
                                                    source_table_name):
    
    list_df = []
    
    for input_path in input_paths:
        df_i = pd.read_csv(input_path, sep="|", encoding="latin1")
        list_df.append(df_i)
    
    df = pd.concat(list_df, axis=0, ignore_index=True)
    
    for col in cols_int_sc_change_ini:
        df[col] = df[col].astype(str)
        df = df[~df[col].str.contains('[A-Za-z]', na=False)] # excluding non-valid code plans
        df[col] = df[col].apply(np.int64)

    mySchema = StructType(
        [StructField("msisdn", LongType(), True),
            StructField("cuse_cust_id", LongType(), True),
            StructField("date_changement", StringType(), True),
            StructField("ancien_plan",LongType(), True),
            StructField("ancien_plan_tarifaire", StringType(), True),
            StructField("nouveau_plan", LongType(), True),
            StructField("nouveau_plan_tarifaire", StringType(), True)])
    
    df = spark.createDataFrame(df, schema=mySchema)
    
    output_path = generate_preproc_path_ini(source_table_name, step=0)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
def rename_columns_sc_change(df):
    
    df = (
        df.withColumnRenamed('cuse_cust_id', 'cust_id')
        .withColumnRenamed('date_changement', 'date')
        .withColumnRenamed('ancien_plan', 'origin_code')
        .withColumnRenamed('ancien_plan_tarifaire', 'origin_name')
        .withColumnRenamed('nouveau_plan', 'new_code')
        .withColumnRenamed('nouveau_plan_tarifaire', 'new_name')
)
    
    return df
  
def add_correct_date_column(df):
    
    df = df.withColumn("date", F.to_date(F.col("date"), "dd-MM-yyyy"))
        
    return df

def convert_to_base(df, min_date, max_date):
    
    print("Creating base_df that has all the combinations between msisdn in df and dates between begin_date and end_date ...")
    msisdn_df = df.select('msisdn').distinct()
    #min_date = df.agg({'date': 'min'}).collect()[0]["min(date)"]
    #max_date = df.agg({'date': 'max'}).collect()[0]["max(date)"] + datetime.timedelta(days = 1)
    max_date = max_date + datetime.timedelta(days = 1)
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
def main(input_paths_sc_change_ini, cols_int_sc_change_ini, source_table_name, min_date, max_date):
    
    # 0. CONVERTING TO PYSPARK
    print("0. CONVERTING TO PYSPARK ~~~~~~")
    convert_and_save_sc_change_to_spark_with_schema(input_paths_sc_change_ini,
                                                    cols_int_sc_change_ini,
                                                    source_table_name)
        
    # 1. RENAMING COLUMNS & ADDING CORRECTLY FORMATED DATE COLUMN
    print("1. RENAMING COLUMNS & ADDING CORRECTLY FORMATED DATE COLUMN ~~~~~~")
    df = spark.read.parquet(generate_preproc_path_ini(source_table_name, step=0))
    df = rename_columns_sc_change(df)
    df = add_correct_date_column(df)
    df = df.withColumn("is_day_sc_change", F.lit(1)) # column filled with 1 added for future switch to base format
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=1)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
    # 2. CONVERTING TO BASE FORMAT
    df = spark.read.parquet(generate_preproc_path_ini(source_table_name, step=1))
    df = convert_to_base(df, min_date, max_date)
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

    print('sc_change_preproc_ini.py launched!') 
    main(input_paths_sc_change_ini, cols_int_sc_change_ini,
         source_table_name="sc_change",
         min_date = datetime.datetime.strptime('2021-07-01', "%Y-%m-%d"),
         max_date = datetime.datetime.strptime('2022-11-21', "%Y-%m-%d"))