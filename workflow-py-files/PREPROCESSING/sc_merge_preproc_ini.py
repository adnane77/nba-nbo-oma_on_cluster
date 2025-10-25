# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *

# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def merge_sc_complement_and_sc_change(complement_df, change_df, col_MSISDN, col_DATE):
    
    change_df = (
        change_df.withColumnRenamed(col_MSISDN, "msisdn_change")
        .withColumnRenamed(col_DATE, "date_change")
    )
    
    conditions = [
        (complement_df.msisdn == change_df.msisdn_change),
        (complement_df.date == change_df.date_change)
        ]
    
    df = (
        complement_df.join(
            change_df,
            on=conditions,
            how='left')
        .drop("msisdn_change", "date_change")
        .drop(change_df.year)
        .drop(change_df.month)
        .drop(change_df.day)
    )
    
    return df

def add_columns_sc_preproc(df, col_MSISDN, col_DATE):
    
    w_p = w_unbounded_preceding_v1(col_MSISDN, col_DATE)
    w_f = w_unbounded_following(col_MSISDN, col_DATE)
    
    df = (
        df.fillna(0, subset=["is_day_sc_change"])
        .withColumn(
            "change_index", 
            F.sum(F.col("is_day_sc_change")).over(Window().partitionBy(F.col(col_MSISDN)).orderBy(col_DATE)))
        .withColumn(
            "plan_code_before_change",
            F.first(F.col("origin_code"), True).over(w_f))
        .withColumn(
            "plan_name_before_change",
            F.first(F.col("origin_name"), True).over(w_f))
        .withColumn(
            "plan_code_after_change",
            F.last(F.col("new_code"), True).over(w_p))
        .withColumn(
            "plan_name_after_change",
            F.last(F.col("new_name"), True).over(w_p))
        .withColumn(
            "plan_code",
            F.when(~F.col("plan_code_after_change").isNull(),
                   F.col("plan_code_after_change"))
            .otherwise(F.when(~F.col("plan_code_before_change").isNull(),
                              F.col("plan_code_before_change"))
                       .otherwise(F.col('code_plan'))))
        .withColumn(
            "plan_name",
            F.when(~F.col("plan_name_after_change").isNull(),
                   F.col("plan_name_after_change"))
            .otherwise(F.when(~F.col("plan_name_before_change").isNull(),
                              F.col("plan_name_before_change"))
                       .otherwise(F.col('plan_tarifaire'))))
    )
    
    return df
        
# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(input_path_sc_complement, input_path_sc_change, source_table_name, col_MSISDN, col_DATE):
    
    # 0. MERGING SC_COMPLEMENT AND SC_CHANGE
    print("0. MERGING SC_COMPLEMENT AND SC_CHANGE ~~~~~~")
    complement_df = spark.read.parquet(input_path_sc_complement)
    change_df = spark.read.parquet(input_path_sc_change)
    df = merge_sc_complement_and_sc_change(complement_df, change_df, col_MSISDN, col_DATE)
    
    # 1. COMPUTING ACTIVE PLAN FOR EACH MSISDN/DATE PAIR
    print("1. COMPUTING ACTIVE PLAN FOR EACH MSISDN/DATE PAIR ~~~~~~")
    df = add_columns_sc_preproc(df, col_MSISDN, col_DATE)

    # 2. CONVERTING TO BASE FORMAT
    print("2. SAVING TO PARQUET ~~~~~~")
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

    print('sc_merge_preproc_ini.py launched!') 
    main(input_path_sc_complement, input_path_sc_change,
         source_table_name = "sc_merge",
         col_MSISDN = "msisdn",
         col_DATE = "date")