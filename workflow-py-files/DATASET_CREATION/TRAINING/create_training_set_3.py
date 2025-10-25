# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *
from utils import w_unbounded_following
# from entities.offer import Offer
# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def features_previous_next_bill_date(df):

    cols_next_bill_1 = ["year", "month", "bill"]
    cols_next_bill_2 = ["temp_year_prev", "temp_month_prev", "bill"]
    cols_next_bill_3 = ["temp_year_next", "temp_month_next", "bill"]
    
    df = (
        df.withColumn(
            "temp_date_prev",
            F.add_months(F.col("date"), -1))
        .withColumn(
            "temp_year_prev",
            F.year(F.col("temp_date_prev")))
        .withColumn(
            "temp_month_prev",
            F.month(F.col("temp_date_prev")))
        .withColumn(
            "temp_date_next",
            F.add_months(F.col("date"), 1))
        .withColumn(
            "temp_year_next",
            F.year(F.col("temp_date_next")))
        .withColumn(
            "temp_month_next",
            F.month(F.col("temp_date_next")))
        .withColumn(
            "temp_PREV_BILL_DATE",
            F.when((F.col("bill")==18) & (F.col("day")<18),
                F.to_date(F.concat_ws("-", *cols_next_bill_2).cast("date"), "yyyy-MM-dd"))
            .otherwise(F.to_date(F.concat_ws("-", *cols_next_bill_1).cast("date"), "yyyy-MM-dd")))
        .withColumn(
            "temp_NEXT_BILL_DATE",
            F.when((F.col("bill")==18) & (F.col("day")<18),
                F.to_date(F.concat_ws("-", *cols_next_bill_1).cast("date"), "yyyy-MM-dd"))
            .otherwise(F.to_date(F.concat_ws("-", *cols_next_bill_3).cast("date"), "yyyy-MM-dd")))
        .withColumn(
            "temp_DAYS_TILL_NEXT_BILL_DATE",
            F.datediff(F.col("temp_NEXT_BILL_DATE"), F.col("date")))
    )
    
    return df

def features_days_till_next_SUSP_S03(df, col_MSISDN, col_DATE):
    
    w = w_unbounded_following(col_MSISDN, col_DATE)

    df = (
        df.withColumn(
            "temp_IS_SUSP_S03",
            F.when((F.col("status")=="SUSP_S03") & (F.col("streak_counter")==1),1).otherwise(0))
        .withColumn(
            "temp_IS_ACTIVE",
            F.when(F.col("status").isin("ACTIV", "REHAB_S01", "REHAB_S03"), 1).otherwise(0))
        .withColumn(
            "temp_DATE_SUSP_S03",
            F.when(F.col("temp_IS_SUSP_S03")==1, F.col("date")))
        .withColumn(
            "temp_NEXT_SUSP_S03_DATE",
            F.first(F.col("temp_DATE_SUSP_S03"), ignorenulls=True).over(w))
        .withColumn(
            "temp_DAYS_TILL_NEXT_SUSP_S03_FROM_PREV_BILL_ACTIVE",
            F.when((F.col("temp_IS_ACTIVE")==1),
                F.datediff(F.col("temp_NEXT_SUSP_S03_DATE"), F.col("temp_PREV_BILL_DATE"))))
        .withColumn(
            "temp_DAYS_TILL_NEXT_SUSP_S03_FROM_NEXT_BILL_ACTIVE",
            F.when((F.col("temp_IS_ACTIVE")==1),
                F.datediff(F.col("temp_NEXT_SUSP_S03_DATE"), F.col("temp_NEXT_BILL_DATE"))))
    )
    
    return df

def clean_msisdn_early_SUSP_S03(df):

    MSISDN_SUSP_S03_less_79 = (
        df.filter((F.col('temp_DAYS_TILL_NEXT_SUSP_S03_FROM_PREV_BILL_ACTIVE')<79) & (~F.col('temp_DAYS_TILL_NEXT_SUSP_S03_FROM_PREV_BILL_ACTIVE').isNull()))
        .select(F.col('msisdn'))
        .distinct()
        .rdd.map(lambda r: r[0])
        .collect()
    )
    df = df.filter(~F.col('msisdn').isin(MSISDN_SUSP_S03_less_79))
    
    return df

def create_target(df, days_till_next_bill_date, min_days_till_S03, max_days_till_S03):

    df = (
        df.withColumn(
            "LABEL_SUSP_S03",
            F.when(((F.col("temp_IS_ACTIVE")==1) &
                    (F.col("temp_DAYS_TILL_NEXT_BILL_DATE")==days_till_next_bill_date) &
                    (F.col("temp_DAYS_TILL_NEXT_SUSP_S03_FROM_NEXT_BILL_ACTIVE")>=min_days_till_S03) &
                    (F.col("temp_DAYS_TILL_NEXT_SUSP_S03_FROM_NEXT_BILL_ACTIVE")<=max_days_till_S03)), 1)
            .otherwise(
                F.when((F.col("temp_IS_ACTIVE")==1) &
                    (F.col("temp_DAYS_TILL_NEXT_BILL_DATE")==days_till_next_bill_date), 0)))
    )
    
    return df    
    
def filter_out_dates_training(df, days_to_drop_beginning, days_to_drop_end):

    earliest_date = (
        df.select(F.min('date')).rdd.flatMap(lambda x: x).collect()[0] + datetime.timedelta(days=days_to_drop_beginning)
    )
    latest_date = (
        df.select(F.max('date')).rdd.flatMap(lambda x: x).collect()[0] - datetime.timedelta(days=days_to_drop_end)
    )
    
    df = df.filter(F.col('date')>earliest_date)
    df = df.filter(F.col('date')<latest_date)
    
    return df

# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(days_till_next_bill_date, min_days_till_S03, max_days_till_S03, days_to_drop_beginning,
         days_to_drop_end, training_set_path, table_name, col_MSISDN, col_DATE):
    
    input_path = generate_merge_features_path_ini(step="final")
    df = spark.read.parquet(input_path)

    df = df.select(['msisdn',
        'date',
        'status',
        'ACTIV_date',
        'bill',
        'TENURE',
        'streak_counter',
        #  'TARGET_SUSP_S03',
        'year',
        'month',
        'day'])
    df = df.filter(F.col('date')>datetime.date(2022,6,1))
    # df = df.filter(F.col('date')<datetime.date(2022,12,31))
    df = df.dropDuplicates()
    df = df.dropDuplicates(['msisdn','date'])
    print("Creating features related to previous/next billing date (PREV_BILL_DATE / NEXT_BILL_DATE / DAYS_TILL_NEXT_BILL_DATE)...")
    df = features_previous_next_bill_date(df)
    
    print("Creating features with number of days till next SUSP_S03 from previous and from next bill date ...")
    df = features_days_till_next_SUSP_S03(df, col_MSISDN, col_DATE)
    
    print("Removing MSISDNs that are active at a given time and that have a 'SUSP_S03' happening less than 79 days after the previous billing date ...")
    df = clean_msisdn_early_SUSP_S03(df)

    print("Creating target ...")
    df = create_target(df, days_till_next_bill_date, min_days_till_S03, max_days_till_S03)

    print("Filtering out rows where LABEL_SUSP_S03 is null ...")
    df = df.filter((F.col('LABEL_SUSP_S03')==0)|(F.col('LABEL_SUSP_S03')==1))

    print("Filtering out rows where customer has a tenure of less than 90 days ...")
    df = df.filter(F.col("TENURE")>90)

    print("Filtering out periods that don't allow enough history for feature creation or that don't allow full observation of target ...")
    df = filter_out_dates_training(df, days_to_drop_beginning, days_to_drop_end)
    
    print("Dropping temporary columns ...")
    initial_cols_to_drop = initial_cols_to_drop_by_table[table_name]
    df = drop_temp_cols(df, initial_cols_to_drop)
    
    print("Saving training dataset ...")
    # Offer(type_offer='all').save_parquet(df)
    if "year" not in df.columns:
        df = df.withColumn("year", F.year("date"))
    if "month" not in df.columns:
        df = df.withColumn("month", F.month("date"))
    if "day" not in df.columns:            
        df = df.withColumn("day", F.dayofmonth("date"))
    output_path = training_set_path
    df.write.format("parquet").mode("append").partitionBy("year", "month", "day").option("path", output_path).save()

# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~    
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")

    training_set = 'gs://nba-nbo-training-set/all_training_set_2023-05-02'
    
    print('create_training_set.py launched!')
    main(days_till_next_bill_date, min_days_till_S03, max_days_till_S03,
         days_to_drop_beginning, days_to_drop_end, training_set_path,
         table_name = "training_set",
         col_MSISDN = "msisdn",
         col_DATE = "date")