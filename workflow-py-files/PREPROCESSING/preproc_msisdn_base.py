#%%
# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from utils import create_spark_session, w_unbounded_preceding_v2,fill_forward,fill_backward,save_partition_parquet_by_date, preproccesing_basic_table,generate_series_dates_between,get_last_table_extract,w_unbounded_preceding_v1,w_unbounded_following
from pyspark.sql.types import *
from conf_class import Table_nba_nbo
import datetime
import pyspark.sql.functions as F
from pyspark.sql.window import Window
import datetime
from functools import reduce
from google.cloud import storage
#%% TODO to put in utils whe, check if the one for pandas in utils is not use somewhere else
# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def check_and_drop_nas(df, threshold_nas):
#     count_nas_all = df.select([F.count(F.when(F.isnan(c) , c)).alias(c) for c in df.columns]
#    ).count()
    dict_nan = {col:df.filter(F.isnan(col)).count() for col in df.columns}

    # TODO to update 
    if sum(dict_nan.values()) == 0:
        print("   No NaNs in the table.")
    else:
        for col,val in dict_nan.items():
        # for col in df.columns:
            print("   Dealing with NaNs in col", col, "...")
            if val == 0:
                print("      No NaNs.")
            else:
                prop_nas = round(val / df.count(), 5)
                print("      Proportion of NaNs:", prop_nas)
                # TODO udpate to work with pyspark 
                if prop_nas < threshold_nas:
                    df = df.dropna(subset=[col]).reset_index(drop=True)
                    print("      Column cleaned.")
                else:
                    raise ValueError("      Too many NaNs, check source.")
        print("   Table cleaned!")
    
    return df    

#%%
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
        .withColumn(
            new_status_col, F.regexp_replace(new_status_col, 'Résiliation', 'RESIL'))        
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
#%%
def preprocess_step_1(df):
    
    # print("1. PREPROCESSING, STEP 1 ~~~~~~")
    
    # df = spark.read.parquet(path_preproc_msisdn_base_1)
    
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
#%%    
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
#%%        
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
#%%    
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
#%%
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
#%%
def delete_temp_bucket(agent_table,table_name):

    # connect client storage
    storage_client = storage.Client()
    # find temp bucket
    bucket_temp = '{}/temp/'.format(table_name)
    # define bucket name
    bucket_name = agent_table.TABLE_DICT[table_name]['preprocessing'].split('/')[2]    
    bucket = storage_client.get_bucket(bucket_name)
    blobs = bucket.list_blobs(prefix=bucket_temp)

    # delete all folder and subfolder inside of temp bucket
    for blob in blobs:
        blob.delete()
        # print(blob)    
    print('Blobs from temp bucket deleted')
#%%
# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(agent_table, threshold_2, threshold_3,
         threshold_6, max_days_SUSP_S01):
    
    ############ A AUTOMATISER ###############
    # find extraction period
    # TODO set begin date as date in base preproc put back as begin_date with 2 weeks when overwrite mode is not used anymore to save
    begin_date = '2021-07-01'
    # begin_date = datetime.datetime.strptime(get_last_table_extract(agent_table.GCP_PATH['raw-data']['path'],'traffic_data',agent_table.extraction_date).split('_')[0],'%Y%m%d')
    end_date = agent_table.extraction_date
    # end_date = datetime.datetime.strptime(get_last_table_extract(agent_table.GCP_PATH['raw-data']['path'],table_name,agent_table.extraction_date).split('_')[1],'%Y%m%d')

    ##########################################

    # 0. READING LAST EXTRACT WITH PYSPARK
    table_name = 'msisdn_base'
    print('Preprocessin table : {} '.format(table_name))    
    # find table schema and read csv file from last extracted files
    table_schema = agent_table.get_table_schema(table_name)
    last_file = get_last_table_extract(agent_table.GCP_PATH['raw-data']['path'],table_name,agent_table.extraction_date)
    input_path = '{}/{}.csv'.format(agent_table.TABLE_DICT[table_name]['raw-data'],last_file)
    df = spark.read.option("header",True).option("delimiter", agent_table.TABLE_DICT[table_name]['csv_delimiter']).schema(table_schema).csv(input_path)

    print("Dealing with NaNs ...")
    df = check_and_drop_nas(df, 0.001)

    # Not use because first preprocess function use as argument direclty df and not path -> to update if memory problem with spark
    # print("Saving to parquet ...")
    # output_path = agent_table.generate_preproc_path_ini(table_name, step=0)
    # df.write.format("parquet").mode("overwrite").option("path", output_path).save()

    # 1. PREPROCESSING, STEP 1
    df = preprocess_step_1(df)
    print("Saving to parquet ...")
    output_path = agent_table.generate_preproc_path_ini(table_name, step=1)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()

    # 2. PREPROCESSING, STEP 2
    df = preprocess_step_2(agent_table.generate_preproc_path_ini(table_name, step=1), threshold_2)
    print("Saving to parquet ...")
    output_path = agent_table.generate_preproc_path_ini(table_name, step=2)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()

    # 3. PREPROCESSING, STEP 3
    df = preprocess_step_3(agent_table.generate_preproc_path_ini(table_name, step=2), threshold_3)
    print("Saving to parquet ...")
    output_path = agent_table.generate_preproc_path_ini(table_name, step=3)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()

    # 4. CONVERTING TO BASE FORMAT, STEP 1
    df = convert_to_base_step_1(agent_table.generate_preproc_path_ini(table_name, step=3),
                                begin_date, end_date, spark)
    print("Saving to parquet ...")
    output_path = agent_table.generate_preproc_path_ini(table_name, step=4)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()

    # 5. CONVERTING TO BASE FORMAT, STEP 2
    df = convert_to_base_step_2(agent_table.generate_preproc_path_ini(table_name, step=4))
    print("Saving to parquet ...")
    output_path = agent_table.generate_preproc_path_ini(table_name, step=5)
    df.write.format("parquet").mode("overwrite").option("path", output_path).save()

    # 6. PROCESSING POST-CONVERSION TO BASE FORMAT
    df = process_post_convert_to_base(agent_table.generate_preproc_path_ini(table_name, step=5),
                                        begin_date, threshold_6, max_days_SUSP_S01)
    print("Saving to parquet ...") 
    save_partition_parquet_by_date(df,spark,agent_table.TABLE_DICT[table_name]['preprocessing'],'date',saving_mode='overwrite')    
    print('{} saved partition by date into {}'.format(table_name,agent_table.TABLE_DICT[table_name]['preprocessing']))
    
    # print("Saving to parquet ...")
    # if "year" not in df.columns:
    #     df = df.withColumn("year", F.year("date"))
    # if "month" not in df.columns:
    #     df = df.withColumn("month", F.month("date"))
    # if "day" not in df.columns:            
    #     df = df.withColumn("day", F.dayofmonth("date"))   
    
    # output_path = agent_table.TABLE_DICT[table_name]['preprocessing']
    # df.write.format("parquet").mode("overwrite").partitionBy("year", "month", "day").option("path", output_path).save()
 
    # TODO add deleting of temp bucket 
    # 7. DELETE TEMP BUCKET 
    delete_temp_bucket(agent_table,table_name)
    
    print("DONE!")
#%%
# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~    
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")
    # define var today_date if extraction date is different than yesterday-> put it as args when Table_nba_nbo is declared : agent_table = Table_nba_nbo(today_date)
    # create object table to access all path for each table
    agent_table = Table_nba_nbo()
    print('msisdn_base_preproc.py launched!') 
    main(agent_table, threshold_2 = 0.01, threshold_3 = 0.01,
            threshold_6 = 0.05, max_days_SUSP_S01 = 78)
    
