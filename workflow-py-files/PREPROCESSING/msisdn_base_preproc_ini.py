# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *

# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def update_types_msisdn_base(df):
    
    df['msisdn'] = df['msisdn'].astype(int)
    df['bill_cycle'] = df['bill_cycle'].astype(int)
    
    return df

def convert_msisdn_base_to_spark_with_schema(df):
    
    mySchema = StructType(
        [StructField("msisdn", LongType(), True),
         StructField("bill_cycle", LongType(), True),
         StructField("date_event", StringType(), True),
         StructField("status", StringType(), True)])
    
    df = spark.createDataFrame(df, schema=mySchema)
    
    return df

def concise_status_names(df, new_status_col):
    
    df = (
        df.withColumn(
            new_status_col, F.regexp_replace('status', '  ', '_'))
        .withColumn(
            new_status_col, F.regexp_replace(new_status_col, ' ', '_'))
        .withColumn(
            new_status_col, F.regexp_replace(new_status_col, 'SUSPENSION', 'SUSP'))
        .withColumn(
            new_status_col, F.regexp_replace(new_status_col, 'REHABILITATION', 'REHAB'))
        .withColumn(
            new_status_col, F.regexp_replace(new_status_col, 'DEACTIVATION', 'DEACTIV'))
        .withColumn(
            new_status_col, F.regexp_replace(new_status_col, 'RÃ©siliation', 'RESIL'))
        .withColumn(
            new_status_col, F.regexp_replace(new_status_col, 'ACTIVATION', 'ACTIV'))
        )
    
    return df

def convert_to_pyspark(input_path_preproc_msisdn_base):
    
    print("0. CONVERTING TO PYSPARK ~~~~~~")
    
    print("Reading input_path_preproc_msisdn_base ...")
    df = pd.read_csv(input_path_preproc_msisdn_base, sep="|", encoding="latin1")
    
    print("Dealing with NaNs ...")
    df = check_and_drop_nas(df, 0.001)
    
    print("Dealing with types ...")
    df = update_types_msisdn_base(df)
    
    print("Converting to Spark ...")
    df = convert_msisdn_base_to_spark_with_schema(df)
    
    return df

def preprocess_step_1(path_preproc_msisdn_base_1):
    
    print("1. PREPROCESSING, STEP 1 ~~~~~~")
    
    df = spark.read.parquet(path_preproc_msisdn_base_1)
    
    print("Adding date with correct formating ...")
    df = df.withColumn("date", F.to_date(F.col("date_event"),"dd/MM/yyyy HH:mm:ss"))
    
    print("Creating 'status_new' column with more concise status names ...")
    df = concise_status_names(df, "status_new")
    
    print("Creating variable that gives latest activation date for the MSISDN before the observation ...")
    df = df.withColumn("ACTIV", F.when(F.col("status_new")=="ACTIV", F.col('date')))
    w = w_unbounded_preceding_v1("MSISDN", "date")
    df = df.withColumn("date_ACTIV",
                       F.last("ACTIV", True).over(w)).drop(F.col("ACTIV"))
    
    print("Creating variable that gives the latest hh:mm:ss observed for status changes for each MSISDN / day couple ...")
    w_msisdn_date = (
        Window()
        .partitionBy(["msisdn", "date"])
        .orderBy(F.col("date_event").desc())
    )
    df = df.withColumn("max_date", F.first(F.col('date_event')).over(w_msisdn_date))
    
    print("Creating variable that tests for each row if the date_event is equal to the last observed for status change ...")
    df = df.withColumn("is_lastChange", F.when(F.col('max_date')==F.col('date_event'), 1).otherwise(0))
    
    print("Keeping only the rows corresponding to last hh:mm:ss for status change")
    df = df.filter(F.col('is_lastChange')==1).drop(F.col('is_lastChange'))
    
    print("Keeping only necessary columns ...")
    cols_to_keep = ['msisdn', 'date', 'status_new', 'date_ACTIV', 'bill_cycle']
    df = df.select(cols_to_keep)
    
    return df    
    
def preprocess_step_2(path_preproc_msisdn_base_2, threshold_2):
    
    print("2. PREPROCESSING, STEP 2 ~~~~~~")
    
    df = spark.read.parquet(path_preproc_msisdn_base_2)
    
    print("Filtering out MSISDNs for which activation date couldn't be retrieved ...")
    prop = (
        df.filter(F.col('date_ACTIV').isNull()).select(F.col('msisdn')).dropDuplicates().count()
        /df.select(F.col('msisdn')).dropDuplicates().count()
    )
    print("  prop:", round(prop, 10))
    if prop < threshold_2:
        MSISDN_to_drop = df.filter(F.col('date_ACTIV').isNull()).select(F.col('msisdn')).distinct().rdd.map(lambda r: r[0]).collect()
        df = df.filter(~F.col('msisdn').isin(MSISDN_to_drop))
    else:
        raise ValueError("      Too many exceptions, check source.")
    
    print("Creating dummies for status_new ...")
    list_status_new = df.select('status_new').distinct().rdd.map(lambda r: r[0]).collect()
    for col_name in list_status_new:
        df = df.withColumn(
            col_name, F.when(
            F.col('status_new')==col_name, 1).otherwise(0)
        )
    
    print("Grouping by MSISDN and date ...")
    func = [F.sum]
    agg_cv = list_status_new
    expr_cv = [f(F.col(c)) for f in func for c in agg_cv]
    df = df.groupBy("msisdn", "date", "date_ACTIV", "bill_cycle").agg(*expr_cv)
    df = df.toDF(*(c.replace('sum(', '') for c in df.columns))
    df = df.toDF(*(c.replace(')', '') for c in df.columns))
    
    return df
        
def preprocess_step_3(path_preproc_msisdn_base_3, threshold_3):
    
    print("3. PREPROCESSING, STEP 3 ~~~~~~")
    
    df = spark.read.parquet(path_preproc_msisdn_base_3)
    
    print("Creating list of columns for subtypes of S01, for subtypes of S03, and for REHAB_S01 + REHAB_S03 ...")
    types_S01 = list(set([col.replace('SUSP_', '') for col in df.columns if 'SUSP_S01' in col] + [col.replace('REHAB_', '') for col in df.columns if 'REHAB_S01' in col]))
    types_S03 = list(set([col.replace('SUSP_', '') for col in df.columns if 'SUSP_S03' in col] + [col.replace('REHAB_', '') for col in df.columns if 'REHAB_S03' in col]))
    cols_REHAB_S01 = list(set([col for col in df.columns if 'REHAB_S01' in col]))
    cols_REHAB_S03 = list(set([col for col in df.columns if 'REHAB_S03' in col]))
    
    print("Creating columns for S0x that calculate (SUSP_S0x_yy - REHAB_S0x_yy) for each subtype 'yy' of the S0x status ...")
    for col in types_S01:
        df = df.withColumn(col, F.col('SUSP_'+col)-F.col('REHAB_'+col))      
    for col in types_S03:
        df = df.withColumn(col, F.col('SUSP_'+col)-F.col('REHAB_'+col))
        
    print("Depending on the values of newly created columns, infering whether the last status for the MSISDN is S01 or S03 ...")
    condition_SUSP_S03 = reduce(lambda a, b: a | b, map(lambda c: F.col(c) > 0, types_S03))
    df = df.withColumn("is_SUSP_S03", F.when((condition_SUSP_S03) & (F.col("RESIL")==0) & (F.col("ACTIV")==0), 1).otherwise(0))
    condition_SUSP_S01 = reduce(lambda a, b: a | b, map(lambda c: F.col(c) > 0, types_S01))
    df = df.withColumn("is_SUSP_S01", F.when((condition_SUSP_S01) & (F.col("is_SUSP_S03")==0) & (F.col("RESIL")==0) & (F.col("ACTIV")==0), 1).otherwise(0))

    print("Depending on the values of the REHAB columns for S01 and S03, infering whether the last status of the day for the MSISDN is REHAB_S03 or REHAB_S01 ...")
    condition_REHAB_S03 = reduce(lambda a, b: a | b, map(lambda c: F.col(c) > 0, cols_REHAB_S03))
    df = df.withColumn("is_REHAB_S03", F.when((condition_REHAB_S03) & (F.col("is_SUSP_S03")==0) & (F.col("is_SUSP_S01")==0) & (F.col("RESIL")==0) & (F.col("ACTIV")==0), 1).otherwise(0))
    condition_REHAB_S01 = reduce(lambda a, b: a | b, map(lambda c: F.col(c) > 0, cols_REHAB_S01))
    df = df.withColumn("is_REHAB_S01", F.when((condition_REHAB_S01) & (F.col("is_REHAB_S03")==0) & (F.col("is_SUSP_S03")==0) & (F.col("is_SUSP_S01")==0) & (F.col("RESIL")==0) & (F.col("ACTIV")==0), 1).otherwise(0))

    print("Adding columns for RESIL and ACTIV ...")
    df = df.withColumn('is_RESIL', F.col('RESIL'))
    df = df.withColumn('is_ACTIV', F.when(
        (F.col('ACTIV')==1) & (F.col('is_SUSP_S03')==0) & (F.col('is_SUSP_S01')==0) & (F.col('is_REHAB_S03')==0) &
        (F.col('is_REHAB_S01')==0) & (F.col('is_RESIL')==0), 1).otherwise(0))
    
    print("Filtering out MSISDNs that would have more than one EOD status at a given date ...")
    df = df.withColumn(
        "test_status",
        F.col('is_ACTIV')+F.col('is_SUSP_S01')+F.col('is_REHAB_S01')+F.col('is_SUSP_S03')+F.col('is_REHAB_S03')+F.col('is_RESIL'))
    prop = (
        df.filter(F.col('test_status')>1).count()
        / df.count()
    )
    print("   prop:", round(prop,10))
    if prop < threshold_3:
        MSISDN_to_drop = df.filter(F.col('test_status')>1).select(F.col('msisdn')).distinct().rdd.map(lambda r: r[0]).collect()
        df = df.filter(~F.col('msisdn').isin(MSISDN_to_drop))
    else:
        raise ValueError("      Too many exceptions, check source.")
    
    print("Creating a column that recaps the EOD status ...")
    df = df.withColumn(
        "status_EOD",
        F.when(F.col('is_ACTIV')==1, 'ACTIV')
        .when(F.col('is_SUSP_S01')==1, 'SUSP_S01')
        .when(F.col('is_REHAB_S01')==1, 'REHAB_S01')
        .when(F.col('is_SUSP_S03')==1, 'SUSP_S03')
        .when(F.col('is_REHAB_S03')==1, 'REHAB_S03')
        .when(F.col('is_RESIL')==1, 'RESIL')
        .otherwise('TBD'))
    
    print("Filter out MSISDNs that don't have an EOD status at a given date ...")
    prop = (
        df.filter(F.col('status_EOD')=='TBD').count()
        / df.count()
    )
    print("   prop:", round(prop,10))
    if prop < threshold_3:
        MSISDN_to_drop = df.filter(F.col('status_EOD')=='TBD').select(F.col('msisdn')).distinct().rdd.map(lambda r: r[0]).collect()
        df = df.filter(~F.col('msisdn').isin(MSISDN_to_drop))
    else:
        raise ValueError("      Too many exceptions, check source.")
    
    return df
    
def convert_to_base_step_1(path_preproc_msisdn_base_4, begin_date, end_date, spark):

    print("4. CONVERTING TO BASE FORMAT, STEP 1 ~~~~~~")
    df = spark.read.parquet(path_preproc_msisdn_base_4)
    
    print("Keeping only necessary columns ...")
    df = df.select(['msisdn', 'date', 'status_EOD', 'date_ACTIV', 'bill_cycle'])
    
    print("Adding 'next_RESIL' variable that gives the following observed RESIL date (if any) for each MSISDN/date couple ...")
    df = df.withColumn('only_RESIL', F.when(F.col('status_EOD')=='RESIL', F.col('date')).otherwise(F.lit(None)))
    w_following = w_unbounded_following("msisdn", "date")
    df = df.withColumn('next_RESIL', F.first('only_RESIL', True).over(w_following)).drop(F.col('only_RESIL'))
    
    print("Keeping only rows for which there is no following RESIL date, or for which RESIL date is after start of observation period ...")
    df = df.filter((F.col('next_RESIL').isNull()) | (F.col('next_RESIL')>=begin_date))
    
    print("Adding variables 'prev_DATE' and 'prev_STATUS' that give for each row the date of previous status change and type of status for the MSISDN/date couple ...")
    w_preceding = w_unbounded_preceding_v2("msisdn", "date")
    df = df.withColumn('prev_DATE', F.last('date').over(w_preceding))
    df = df.withColumn('prev_STATUS', F.last('status_EOD').over(w_preceding))
    df = df.select(['msisdn', 'date', 'status_EOD', 'date_ACTIV', 'bill_cycle', 'prev_DATE', 'prev_STATUS'])
    
    print("Keeping only rows between begin_date and end_date ...")
    df = df.filter((F.col('date')>=begin_date) & (F.col('date')<=end_date))
    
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

def convert_to_base_step_2(path_preproc_msisdn_base_5):

    print("5. CONVERTING TO BASE FORMAT, STEP 2 ~~~~~~")
    
    df = spark.read.parquet(path_preproc_msisdn_base_5)
    
    print("Creating new columns consisting in filling forward and backward the status ...")
    df = fill_forward(df, id_column='msisdn', key_column='date', fill_column='status_EOD', new_col_name='status_ff')
    df = fill_backward(df, id_column='msisdn', key_column='date', fill_column='prev_STATUS', new_col_name='status_fb')

    print("When fill forward of status_EOD is null, applying fill backward of prev_STATUS, else, applying fill forward of status_EOD ...")
    df = df.withColumn('status',
                    F.when(F.col('status_ff').isNull(), F.col('status_fb'))
                    .otherwise(F.col('status_ff')))
    
    print("Creating new columns consisting in filling forward and backward the activation date ...")
    df = fill_forward(df, id_column='msisdn', key_column='date', fill_column='date_ACTIV', new_col_name='ACTIV_ff')
    df = fill_backward(df, id_column='msisdn', key_column='date', fill_column='date_ACTIV', new_col_name='ACTIV_fb')
    
    print("When fill forward of date_ACTIV is null, applying fill backward of date_ACTIV, else, applying fill forward of date_ACTIV ...")
    df = df.withColumn('ACTIV_date',
                   F.when(F.col('ACTIV_ff').isNull(), F.col('ACTIV_fb'))
                   .otherwise(F.col('ACTIV_ff')))
    
    print("Creating new columns consisting in filling forward and backward the bill cycle ...")
    df = fill_forward(df, id_column='msisdn', key_column='date', fill_column='bill_cycle', new_col_name='bill_ff')
    df = fill_backward(df, id_column='msisdn', key_column='date', fill_column='bill_cycle', new_col_name='bill_fb')
    
    print("When fill forward of bill_cycle is null, apply fill backward of bill_cycle, else, apply fill forward of bill_cycle ...")
    df = df.withColumn('bill',
                   F.when(F.col('bill_ff').isNull(), F.col('bill_fb'))
                   .otherwise(F.col('bill_ff')))
    
    print("Adding tenure ...")
    df = df.withColumn('TENURE', F.datediff(F.col('date'), F.col('ACTIV_date')))
    
    print("Keeping only necessary columns ...")
    df = df.select(['msisdn', 'date', 'status', 'ACTIV_date', 'bill', 'TENURE'])
    
    return df

def process_post_convert_to_base(path_preproc_msisdn_base_6, begin_date, threshold_6, max_days_SUSP_S01):

    print("6. PROCESSING POST CONVERSION TO BASE FORMAT ~~~~~~")
    
    df = spark.read.parquet(path_preproc_msisdn_base_6)
    
    print("Removing MSISDNs for which the first date in the table is with status 'SUSP_S01' (because we wouldn't know the last active date for the customers, in case they eventually switch to 'SUSP_S03') ...")
    len_prev = df.select(F.col('msisdn')).distinct().count()
    MSISDN_starting_SUSP_S01 = (
        df.filter((F.col('date')==begin_date) & (F.col('status')=='SUSP_S01'))
        .select(F.col('msisdn'))
        .distinct()
        .rdd.map(lambda r: r[0])
        .collect()
    )
    df = df.filter(~F.col('msisdn').isin(MSISDN_starting_SUSP_S01))
    len_new = df.select(F.col('msisdn')).distinct().count()
    prop = (len_prev - len_new) / len_prev
    print("   prop:", round(prop,10))
    if prop > threshold_6:
        raise ValueError("      Too many exceptions, check source.")
    
    print("Removing MSISDNs for which the first date in the table is with status 'SUSP_S03' (because we wouldn't have the info related to what happened before switching to 'SUSP_S03') ...")
    len_prev = len_new
    MSISDN_starting_SUSP_S03 = (
        df.filter((F.col('date')==begin_date) & (F.col('status')=='SUSP_S03'))
        .select(F.col('msisdn'))
        .distinct()
        .rdd.map(lambda r: r[0])
        .collect()
    )
    df = df.filter(~F.col('msisdn').isin(MSISDN_starting_SUSP_S03))
    len_new = df.select(F.col('msisdn')).distinct().count()
    prop = (len_prev - len_new) / len_prev
    print("   prop:", round(prop,10))
    if prop > threshold_6:
        raise ValueError("      Too many exceptions, check source.")
    
    print("Removing MSISDNs that spent more than X days in 'SUSP_S01' (because they are highly likely to be compromised with a lack of update on status evolution) ...")
    df = (
        df.withColumn(
            "start_streak",
            F.when(F.col("status") != F.lead("status", -1).over(Window.partitionBy("msisdn").orderBy("date")), 1).otherwise(0))
        .withColumn(
            "streak_ID",
            F.sum("start_streak").over(Window.partitionBy("msisdn").orderBy("date")))
        .withColumn(
            "streak_counter",
            F.row_number().over(Window.partitionBy([c for c in ["msisdn", "streak_ID"]]).orderBy("date")))
        )
    len_prev = len_new
    MSISDN_more_than_X_days_SUSP_S01 = (
        df.filter(F.col("status")=="SUSP_S01").filter(F.col("streak_counter")>=max_days_SUSP_S01)
        .select(F.col('msisdn'))
        .distinct()
        .rdd.map(lambda r: r[0])
        .collect()
    )
    df = df.filter(~F.col('msisdn').isin(MSISDN_more_than_X_days_SUSP_S01))
    len_new = df.select(F.col('msisdn')).distinct().count()
    prop = (len_prev - len_new) / len_prev
    print("   prop:", round(prop,10))
    if prop > threshold_6:
        raise ValueError("      Too many exceptions, check source.")
    
    print("Removing MSISDNs that have a 'SUSP_S03' with streak_counter == 1 that is preceded by something else than 'SUSP_S01' ...")
    df = (
        df.withColumn(
            "status_lag",
            F.lag(F.col("status")).over(Window().partitionBy(F.col('msisdn')).orderBy(F.col('date'))))
    )
    len_prev = len_new
    MSISDN_not_SUSP_S01_before_SUSP_S03 = (
        df.filter(F.col('status')=='SUSP_S03')
        .filter(F.col('streak_counter')==1)
        .filter(F.col('status_lag')!='SUSP_S01')
        .select(F.col('msisdn'))
        .distinct()
        .rdd.map(lambda r: r[0])
        .collect()
    )
    df = df.filter(~F.col('msisdn').isin(MSISDN_not_SUSP_S01_before_SUSP_S03))
    len_new = df.select(F.col('msisdn')).distinct().count()
    prop = (len_prev - len_new) / len_prev
    print("   prop:", round(prop,10))
    if prop > threshold_6:
        raise ValueError("      Too many exceptions, check source.")
    
    print("Removing MSISDNs that have at least 2 successive changes to 'SUSP_S01' that are separated by less than 27 days (considered as faulty manual adjustments, because business rule doesn't allow this situation) ...")
    df = (
        df.withColumn(
            "BECOMES_SUSP_S01",
            F.when((F.col("start_streak") == 1) & (F.col("status") == "SUSP_S01"), 1).otherwise(0)))
    df_SUSP_S01 = df.filter(F.col("BECOMES_SUSP_S01")==1)
    df_SUSP_S01 = (
        df_SUSP_S01.withColumn(
            "DATE_LAG",
            F.lag(F.col("date"),1).over(Window().partitionBy(F.col("msisdn")).orderBy(F.col("date"))))
        .withColumn(
            "DUR_BETWEEN_SUSP_S01",
            F.datediff(F.col("date"),F.col("DATE_LAG")))
    )
    len_prev = len_new
    MSISDN_SUSP_S01_lag_less_27 = (
        df_SUSP_S01.filter(F.col("DUR_BETWEEN_SUSP_S01")<=27)
        .select(F.col('msisdn'))
        .distinct()
        .rdd.map(lambda r: r[0])
        .collect()
    )
    df = df.filter(~F.col('msisdn').isin(MSISDN_SUSP_S01_lag_less_27))
    len_new = df.select(F.col('msisdn')).distinct().count()
    prop = (len_prev - len_new) / len_prev
    print("   prop:", round(prop,10))
    if prop > threshold_6:
        raise ValueError("      Too many exceptions, check source.")
    
    print("Removing rows with negative tenure ...")
    df = df.filter(F.col('tenure')>=0)
    
    return df      

# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(input_path_preproc_msisdn_base, spark, source_table_name, threshold_2, threshold_3,
         threshold_6, max_days_SUSP_S01, begin_date, end_date):
    
    # 0. CONVERTING TO PYSPARK
    df = convert_to_pyspark(input_path_preproc_msisdn_base)
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=0)
    
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
    # 1. PREPROCESSING, STEP 1
    df = preprocess_step_1(generate_preproc_path_ini(source_table_name, step=0))
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=1)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
    # 2. PREPROCESSING, STEP 2
    df = preprocess_step_2(generate_preproc_path_ini(source_table_name, step=1), threshold_2)
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=2)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
    # 3. PREPROCESSING, STEP 3
    df = preprocess_step_3(generate_preproc_path_ini(source_table_name, step=2), threshold_3)
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=3)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
    # 4. CONVERTING TO BASE FORMAT, STEP 1
    df = convert_to_base_step_1(generate_preproc_path_ini(source_table_name, step=3),
                                begin_date, end_date, spark)
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=4)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
    # 5. CONVERTING TO BASE FORMAT, STEP 2
    df = convert_to_base_step_2(generate_preproc_path_ini(source_table_name, step=4))
    print("Saving to parquet ...")
    output_path = generate_preproc_path_ini(source_table_name, step=5)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()
    
    # 6. PROCESSING POST-CONVERSION TO BASE FORMAT
    df = process_post_convert_to_base(generate_preproc_path_ini(source_table_name, step=5),
                                      begin_date, threshold_6, max_days_SUSP_S01)
    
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

   
    print('msisdn_base_preproc.py launched!') 
    main(input_path_preproc_msisdn_base, spark,
         source_table_name = "msisdn_base", threshold_2 = 0.01, threshold_3 = 0.01,
         threshold_6 = 0.05, max_days_SUSP_S01 = 78,
         begin_date = '2021-07-01', 
         end_date = '2022-11-21')
        #  end_date = '2022-11-08')