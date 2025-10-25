from conf import *
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import gcsfs
import re
from dateutil.rrule import rrule, MONTHLY
from dateutil.relativedelta import relativedelta
import datetime 
from pyspark.sql.window import Window
from google.cloud import storage

# General function

def create_spark_session(process_name):
    """Create spark session to be able to use spark object and functions

    Args:
        process_name (string): name of session to create

    Returns:
        object: spark object
    """
    spark = SparkSession.builder.appName(process_name).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "GMT+3")
    spark.conf.set("spark.sql.parquet.enableVectorizedReader", "false")
    spark.sql("set spark.sql.legacy.timeParserPolicy=LEGACY")
    spark._jsc.hadoopConfiguration().set("fs.gs.project.id", "ojo-data-squad")
    spark._jsc.hadoopConfiguration().set(
        "fs.gs.auth.service.account.email",
        "spark-service-account@ojo-data-squad.iam.gserviceaccount.com",
    )
    spark._jsc.hadoopConfiguration().set("fs.gs.auth.service.account.enable", "true")
    spark._jsc.hadoopConfiguration().set(
        "fs.gs.auth.service.account.private.key.id",
        "c7c149542499cb60107486c5af13b0939cd2b096",
    )
    spark._jsc.hadoopConfiguration().set(
        "fs.gs.auth.service.account.private.key",
        "-----BEGIN PRIVATE KEY-----\nMIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQCfdzBTjDH+mz+o\n9fzf89aH1/PuJsM+MHiK19iyFHKC+6rbFCbpxv6Hqs0Jxj+EWmL72g7X0pAOBA15\nOvX5+qqwtlYflD3VmpsVPbt4lHYWbDF+PlaUpZK/yiLNZtzZRMl6aNcQJlFnv8jM\np2+asE6G7IGt3/F+NjGlJuWSDmRQtz/rODTJCoj6sNgGzDHrIM5E7zy++kQj6aU8\n2H6HN53uIu+oh6XymW0RNEHXWYT8E/mmiPb6PClE4eCU3B71g9jDvexuErbbOBka\nigiy32Yi/X8WJ9pmNizNCbZFW0/TztrdeYUcmeZNYkMIxUu6jrzMwAsVUaKBVv2M\nnDYjNJkHAgMBAAECggEANt7Ft7HRUBjubj56TTszcdm6exNGckMubyP3UctcXbqo\nHysPerh4w4jfdYIMQAfz8FInclbnL5NwaWsC0YnRqu2Ks+IH5tSEkWoE9GgtO+jt\nnNFpbEuOs8SjdgbzbiVPqHmjqtBsiWUB/H2Olu0ckCuYMZKRn4qZSYkZTEj8dpMU\nbnk8tHqEIluo2FYQ5oM4d2BsRHC74ZjjFSzWOustbcYmqUOuFzU+qxyUHDdPpVK6\nmdtsdXaaoP7ZVsg1mstL/rnKyOrS2Lgxy0ilnJbMLMorFr7BDTIu1MDDxyjv2/VN\nkdwcEjuanlUzC3tG8KrquQkwipGFpQQLSXSHHAwGrQKBgQDN9bkxDTkvq2bci2cn\nsB5eUBcD8Jtio7gmbzXqdS1LTYN1qDG3g6VdPE8GG3OpDOkPlSWuKSG/CdmYsnsK\n5Ls1iTCBzP8Vvb7ZMTIwzsXPSEdLRShH8oRoTAyHdz+oNJ026bexUZwnt9F7JzbY\nNshl9GclyKvwiwpKnAjWer5OfQKBgQDGNZ4hE7AOlat/DK0+Wot6EfnStIKUh0Yt\nWwGTVGVDF6UtGJvSzZ3KnNRN9mFRIkQIOuFUwr3nbxgf83scSNqWhnZDbWZYSiZv\nOmYzEes6qsF3G65jb9w/YcH68WfSowvR54jLTZ6+lEvRJHry6S5IOVBbnxkoLzwj\nYl+LRF4I0wKBgQDBPdZeUZvgQB+ouhs1P6eeseKGTdBdAmObnCioLP0sdDPtxruv\nBZO4IQe8ITGp4XUiq7vI5srE5ccF4CBWHjoQhwG+J8sGaRuRyPjgloE+dQB/fQnI\nR6E4AnKW/6n4djUz+qHhe0LaeTvRIv/waaYpEuFcsCWy8aHcUv5vzoaUOQKBgG10\nqIk9lQjI0DbN6lG3sLRNfvdDpaSd+zwKuJkCjxT41sdLgqlr0MpVxsvy1hT25jjh\nQxQKotJOQDVMwNyCwutC/8YGgPEaqZTc3BkxuQPhzgqXZ7sTx73cn0GT1DC2x004\nHgufJp25yRCKo7bG3D8YH28pMbxGMWCc74Q50e/vAoGBAIYdJ1F8XGCjyQErSMiP\ngijt8P6pJDerAncEMfbrDgBpJd8kX8QVWKXHngIZYgXeEZvyRvDDlbGQwsZG8so9\ndh5vAZoucbApJkXTIMyxnix6v+DSMzOyDa+hty0l/tDm45pVT0jH/eqwtfZ6aDwu\n5K3e3ZefNwrHmr/l/evop5Ba\n-----END PRIVATE KEY-----\n",
    )
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
    #spark.conf.set("spark.sql.sources.partitionOverwriteMode","dynamic")

    
    return spark

def save_partition_parquet_by_date(df, spark, output_path,date_column,saving_mode='append'):
    """_save df partition by date with folder as YYYY/MM/DD with parquet format_

    Args:
        df (_spark_dataframe_): _dataframe to save_
        output_path (_string_): _gcp path_
        date_column (_string_): _date column inside of df_
        saving_mode (str, optional): _description_. Defaults to 'append'.
    """
    accepted_mode = ['append','overwrite']
    
    if saving_mode not in accepted_mode:
        raise ValueError('Saving is not accepted, authorize saving mode {}'.format(accepted_mode))    
    
    if saving_mode == 'overwrite':
        print('Mode overwrite used')
        spark.conf.set("spark.sql.sources.partitionOverwriteMode","dynamic")
    
    # create dates columns to parition the storage based on them
    if "year" not in df.columns:
        df = df.withColumn("year", F.year(F.col(date_column)))
    if "month" not in df.columns:
        df = df.withColumn("month", F.month(F.col(date_column)))
    if "day" not in df.columns:            
        df = df.withColumn("day", F.dayofmonth(F.col(date_column)))
    df.write.mode(saving_mode).partitionBy("year", "month", "day").format('parquet').save(output_path)


# Preprocessing function

def get_extraction_date(today_date):
    """From today_date define extraction date following naming convention for new upload (naming convention are define in README)

    Args:
        today_date (_date_): _date of upload as today_

    Returns:
        _string_: _extraction date of new uploaded file_
    """
    # TODO create interval_extraction date instead of one date ????
    # TODO define extraction data as today - 1
    today_day = today_date.day
    today_month = today_date.month
    today_year = today_date.year
    
    # add 0 if days are inferior than 10 same for months
    if today_day < 10: today_day = '0{}'.format(today_day)
    if today_month < 10: today_month = '0{}'.format(today_month)
    extraction_date = '{}{}{}'.format(today_year,today_month,today_day)
    
    return extraction_date

def get_last_table_extract(gcp_raw_path,table_name,today_date):
    """With table name find inside of associated raw data folder last uploaded files using get_extraction_date to get naming convention associate with extraction date

    Args:
        table_name (_string_): _name of table_
        today_date (_date_): _date of upload as today_

    Raises:
        ValueError: _an error if there is more than one file matching_
    Returns:
        _tab_: _tab with one entry as lst extracted file name as a string_
    """
    input_path = '{}{}'.format(gcp_raw_path,table_name)
    
    # get list of file in this folder who match extraction_date
    extraction_date = get_extraction_date(today_date)
    fs = gcsfs.GCSFileSystem()
    list_match = [i.split('/')[-1].split('.')[0] for i in fs.ls(input_path) if bool(re.search(extraction_date,i.split('/')[-1].split('.')[0].split('_')[-1])) is True ]

    # TODO add condition to split with tab to get date end extraction date 
    if len(list_match) > 1:
        raise ValueError('Too many files matching extraction date - Resolve issue for table {} with following files : {}'.format(table_name,list_match))
    if not list_match:
        raise ValueError('No files matching with date {} for table {}'.format(today_date,table_name))
    
    return list_match[0]

def generate_series_dates_between(start, stop, interval, name_col_date, spark):
    """
    :param start  - lower bound, inclusive
    :param stop   - upper bound, exclusive
    :interval int - increment interval in seconds
    """
    # Determine start and stops in epoch seconds
    start, stop = spark.createDataFrame(
        [(start, stop)], ("start", "stop")
    ).select(
        [F.col(c).cast("timestamp").cast("long") for c in ("start", "stop")
    ]).first()
    # Create range with increments and cast to timestamp
    output = spark.range(start, stop, interval).select(F.col("id").cast("timestamp").alias("value"))\
             .withColumn(name_col_date, F.col("value").cast('date'))\
             .drop(F.col("value"))
    return output

def check_msisdn_column_preproc(df,agent_table,table_name):
    # TODO why not use  withColumnRenamed()
    """_rename msisdn columns if not adequate _

    Args:
        df (_type_): _description_
        agent_table (_type_): _description_
        table_name (_type_): _description_

    Returns:
        _type_: _description_
    """
    msisdn_columns_name = next(iter(agent_table.TABLE_DICT[table_name]['struct_type']))
    if msisdn_columns_name == 'msisdn':
        df_check = df 
    elif msisdn_columns_name == 'MSISDN':
        df_check = df.withColumn("msisdn_bis", F.col("MSISDN")).drop(F.col("MSISDN"))
        df_check = df_check.withColumn("msisdn", F.col("msisdn_bis")).drop(F.col("msisdn_bis"))        
    elif msisdn_columns_name != 'msisdn':
        # df_check = df.withColumn('msisdn',
        #             F.col(msisdn_columns_name)).drop(F.col(msisdn_columns_name))
        df_check = df.withColumnRenamed(msisdn_columns_name, 'msisdn')
    return df_check

def check_date_column_preproc(df,agent_table,table_name):
    """_convert and rename if necessary date columns to adequate format_

    Args:
        df (_spark_dataframe_): _description_
        agent_table (_Table_nba_nbo_): _description_
        table_name (_string_): _description_

    Returns:
        _spark_dataframe_: _df converted and formated_
    """
    if agent_table.TABLE_DICT[table_name]['date_column'] != 'date':
    #     df = df.withColumn('date', F.to_date(F.col(agent_table.TABLE_DICT[table_name]['date_column']),'dd-MM-yyyy')).drop(F.col(agent_table.TABLE_DICT[table_name]['date_column']))
    # else: 
    #     df = df.withColumn('date', F.to_date(F.col(agent_table.TABLE_DICT[table_name]['date_column']),'dd-MM-yyyy'))
       df = df.withColumnRenamed(agent_table.TABLE_DICT[table_name]['date_column'], 'date')

    # df = df.withColumn('date', F.to_date(F.col(agent_table.TABLE_DICT[table_name]['date_column']),'dd-MM-yyyy'))
    df = df.withColumn('date', F.to_date(F.col('date'),'dd-MM-yyyy'))
    
    
    return df

def preproccesing_basic_table(agent_table,table_name,spark,df=None):
    # TODO
    """_summary_

    Args:
        agent_table (_type_): _description_
        table_name (_type_): _description_
        spark (_type_): _description_

    Returns:
        _type_: _description_
    """
    if not df:
        table_schema = agent_table.get_table_schema(table_name)
        df = spark.read.option("header",True).option("delimiter", agent_table.TABLE_DICT[table_name]['csv_delimiter']).schema(table_schema).csv(agent_table.TABLE_DICT[table_name]['raw-data'])

    # fill NaN with associted table value
    # TODO need to add (True:value) as tuple for value of key value_nan
    df = df.na.fill(value=agent_table.TABLE_DICT[table_name]['value_nan'])
    # rename msisdn if necessary
    df = check_msisdn_column_preproc(df,agent_table,table_name)
    # add correct date column
    df = check_date_column_preproc(df,agent_table,table_name)

    df.printSchema() 
    # convert to base format
    df = convert_to_base(df,spark)
    
    return df

def convert_to_base(df,spark):
    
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

def extract_interval_path(end_date,duration):
    """Create a tab with paths for interval define by duration and end_date for CGP respecting storage convention for all table
        Retrieve path until end_date-1
    Args:
        end_date (_date_): _end date of interval requested_
        duration (_integer_): _duration of interval requested in days_
    TODO
    Raises:
        ValueError: _description_
        
    Returns:
        _string_tab_: _Tab of string with every paths_
    """
    # find start date
    start_date = end_date - datetime.timedelta(days=duration)

    # create tab with datetime object per month inside interveal
    dates = [
        dt
        for dt in rrule(
            MONTHLY,
            dtstart=start_date,
            until=end_date + relativedelta(months=+1),
            bymonthday=-1,
        )
    ]
    # create dicts by years as keys then dict with month inside interval as keys
    year_months = {
        k: {i: [] for i in [x.month for x in dates if x.year == k]}
        for k in [x.year for x in dates]
    }
    
    # fill dictionary wiht related days
    while start_date <= end_date:
        year_months[start_date.year][start_date.month].append(start_date.day)
        start_date += datetime.timedelta(days=1)

    interval_paths = []
    for year, months_days in year_months.items():
        for month, days in months_days.items():
            days_len = len(days)
            days = "{" + str(days).strip("[]").replace(" ", "") + "}"
            path_ = 'year={}/month={}/day={}'.format(year, month, days)
            if days_len > 0:
                interval_paths.append(path_)

    return interval_paths

def trigger_pipeline(pipeline_path, today_date, suffix=""):
    # Set up Google Storage
    storage_client = storage.Client()
    bucket_name = pipeline_path.split("/")[
        2
    ]  #'nba-nbo-churn-prediction-trigger-774451448797'
    bucket = storage_client.bucket(bucket_name)

    # Trigger we want to add
    today_date = datetime.date.today()
    trigger_path = "_SUCCESS_" + suffix + str(today_date)

    i = 0
    stats = True

    # To trigger the pipeline a new file must be added :
    # If we run the trigger more than once during the same day we need to create versionning
    while stats:
        new_path = (trigger_path).replace("-", "_") + "_V" + str(i)
        if i == 0:
            new_path = (trigger_path).replace("-", "_")
        i += 1
        if i > 30:
            print(
                "CAREFUL : More than 30 triggers have been created today. Please check everything is normal "
            )
            break
            
        stats = storage.Blob(bucket=bucket, name=new_path).exists(storage_client)
    name = bucket.blob(new_path)
    name.upload_from_string("")
    
def check_and_drop_nas(df, threshold_nas):
    count_nas_all = df.isna().sum().sum()
    if count_nas_all == 0:
        print("   No NaNs in the table.")
    else:
        for col in df.columns:
            print("   Dealing with NaNs in col", col, "...")
            count_nas = df[col].isna().sum()
            if count_nas == 0:
                print("      No NaNs.")
            else:
                prop_nas = round(count_nas / len(df), 5)
                print("      Proportion of NaNs:", prop_nas)
                if prop_nas < threshold_nas:
                    df = df.dropna(subset=[col]).reset_index(drop=True)
                    print("      Column cleaned.")
                else:
                    raise ValueError("      Too many NaNs, check source.")
    print("   Table cleaned!")
    
    return df    

def w_unbounded_preceding_v1(col_MSISDN, col_DATE):
    
    w = (
        Window()
        .partitionBy(F.col(col_MSISDN))
        .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
        .rangeBetween(Window.unboundedPreceding, 0)
    )
    
    return w

def w_unbounded_preceding_v2(col_MSISDN, col_DATE):
    
    w = (
        Window()
        .partitionBy(F.col(col_MSISDN))
        .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
        .rangeBetween(Window.unboundedPreceding, -1)
    )
    
    return w
    


def w_unbounded_following(col_MSISDN, col_DATE):
    
    w = (
        Window()
        .partitionBy(F.col(col_MSISDN))
        .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
        .rangeBetween(0, Window.unboundedFollowing)
    )
    
    return w


def fill_forward(df, id_column, key_column, fill_column, new_col_name):

    # Fill null's with last *non null* value in the window
    ff = df.withColumn(
        new_col_name,
        F.last(fill_column, True) # True: fill with last non-null
        .over(
            Window.partitionBy(id_column)
            .orderBy(key_column)
            .rowsBetween(Window.unboundedPreceding, 0))
        )

    return ff

def fill_backward(df, id_column, key_column, fill_column, new_col_name):

    # Fill null's with first *non null* value in the window
    fb = df.withColumn(
        new_col_name,
        F.first(fill_column, True) # True: fill with first non-null
        .over(
            Window.partitionBy(id_column)
            .orderBy(key_column)
            .rowsBetween(0, Window.unboundedFollowing))
        )

    return fb

# FEATURE ENGINEERING

def define_msisdn_window_past(col_MSISDN, col_DATE, num_days_start, num_days_end):

    days = lambda i: i * 86400

    msisdn_window = (
        Window()
        .partitionBy(F.col(col_MSISDN))
        .orderBy(F.col(col_DATE).cast("timestamp").cast("long"))
        .rangeBetween(-days(num_days_start), -days(num_days_end))
    )
  
    return msisdn_window

def df_activation_date(input_path_msisdn_base, spark):
    
    df = spark.read.parquet(input_path_msisdn_base)
    df_grouped = df.groupBy("msisdn", "ACTIV_date").count().select("msisdn", "ACTIV_date")
    window = Window.partitionBy(F.col("msisdn")).orderBy(F.col("ACTIV_date").desc())
    df_ACTIV_date = (
        df_grouped.withColumn("row", F.row_number().over(window))
        .filter(F.col("row") == 1).drop("row")
        )

    return df_ACTIV_date

def keep_only_rows_after_activation_date(df, col_DATE):
    
    df = df.filter(F.col(col_DATE)>=F.col("ACTIV_date"))
    
    return df

def add_activation_date(df, df_ACTIV_date):
    
    df = (
        df.join(
            df_ACTIV_date,
            [df.msisdn == df_ACTIV_date.msisdn],
            "left")
        .drop(df_ACTIV_date.msisdn)
    )
    
    return df
# %%
def create_features_sum(df,table_name,col_feature,msisdn_1M,msisdn_2M,msisdn_3M,sum_type):
    '''_Create features related to count of features or number of days_

    Args:
        df (_object_): _spark dataframe_
        agent_table (_object_): _object Table_nba_nbo from conf_class_
        table_name (_string_): _description_
        sum_type (_string_): _description_
        msisdn_3M (_window_): _description_
        msisdn_2M (_window_): _description_
        msisdn_1M (_window_): _description_

    Returns:
        _object_: _spark dataframe with new features with rolling average and evolution_
    '''
    

    
    # TODO update colums value string instead of list
    # col_feature = agent_table.FEATURE_TABLE_SUM[table_name][sum_type][0]
    
    if sum_type == 'IS_DAY_NO':
        threshold = 0.001
        df = df.withColumn(
                "temp_{}_{}".format(sum_type,table_name),
                F.when((F.col(col_feature)<threshold) | (F.col(col_feature).isNull()),F.lit(1)).otherwise(0))
        col_feature = "temp_{}_{}".format(sum_type,table_name)  
    
    elif sum_type == 'IS_REFILL':
        df = df.withColumn(
                "temp_{}".format(sum_type),
                F.when(~F.col(col_feature).isNull(), F.lit(1)).otherwise(F.lit(0)))
        col_feature = "temp_{}".format(sum_type)                
        sum_type = 'COUNT'
        
    table_name = table_name.upper()
                           
    df = (
        df.withColumn(
            'temp_{}_{}_3M'.format(sum_type,table_name),
            F.sum(F.col(col_feature)).over(msisdn_3M))
        .withColumn(
            'temp_{}_{}_2M'.format(sum_type,table_name),
            F.sum(F.col(col_feature)).over(msisdn_2M))
        .withColumn(
            'temp_{}_{}_1M'.format(sum_type,table_name),
            F.sum(F.col(col_feature)).over(msisdn_1M))
        .withColumn(
            'AVG_{}_{}_3M'.format(sum_type,table_name),
            F.col('temp_{}_{}_3M'.format(sum_type,table_name))/90)
        .withColumn(
            'AVG_{}_{}_2M'.format(sum_type,table_name),
            F.col('temp_{}_{}_2M'.format(sum_type,table_name))/60) 
        .withColumn(
            'AVG_{}_{}_1M'.format(sum_type,table_name),
            F.col('temp_{}_{}_1M'.format(sum_type,table_name))/30)
        .withColumn(
            'EVOL_AVG_{}_{}_2M-vs-3M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_2M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_3M'.format(sum_type,table_name)))
        .withColumn(
            'EVOL_AVG_{}_{}_1M-vs-2M'.format(sum_type,table_name),
            F.col('AVG_{}_{}_1M'.format(sum_type,table_name)) - F.col('AVG_{}_{}_2M'.format(sum_type,table_name)))
    )

    return df

def create_features_count_consec_days_without(df,table_name, msisdn_Mminus1, msisdn_Mminus2, msisdn_Mminus3):
    """Create features from numbers days to maximun number without use of the features 

    Args:
        df (_object_): _spark dataframe_
        table_name (_string_): _description_
        msisdn_Mminus1 (_window_): _description_
        msisdn_Mminus2 (_window_): _description_
        msisdn_Mminus3 (_window_): _description_

    Returns:
        _spark dataframe_: _Dataframe with new features with avg and evolution of it_
    """
    table_name = table_name.upper()
    col_MSISDN = 'msisdn' 
    col_DATE = 'date'
    
    df = (
        df.withColumn(
            "temp_start_streak",
            F.when(F.col("temp_IS_DAY_NO_{}".format(table_name)) != F.lead("temp_IS_DAY_NO_{}".format(table_name), -1).over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)), 1).otherwise(0))
        .withColumn(
            "temp_streak_id",
            F.sum("temp_start_streak").over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)))
        .withColumn(
            "temp_streak_counter",
            F.row_number().over(Window.partitionBy([c for c in [col_MSISDN, "temp_streak_id"]]).orderBy(col_DATE)))
        .withColumn(
             "temp_streak_counter_0",
             F.col("temp_streak_counter")*F.col("temp_IS_DAY_NO_{}".format(table_name)))
        .withColumn(
             "MAX_CONSEC_DAYS_NO_{}_M-3".format(table_name),
             F.max("temp_streak_counter_0").over(msisdn_Mminus3))
        .withColumn(
             "MAX_CONSEC_DAYS_NO_{}_M-2".format(table_name),
             F.max("temp_streak_counter_0").over(msisdn_Mminus2))
        .withColumn(
             "MAX_CONSEC_DAYS_NO_{}_M-1".format(table_name),
             F.max("temp_streak_counter_0").over(msisdn_Mminus1))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_NO_{}_M-2_vs_M-3".format(table_name),
            F.col("MAX_CONSEC_DAYS_NO_{}_M-2".format(table_name))-F.col("MAX_CONSEC_DAYS_NO_{}_M-3".format(table_name)))
        .withColumn(
            "EVOL_MAX_CONSEC_DAYS_NO_{}_M-1_vs_M-2".format(table_name),
            F.col("MAX_CONSEC_DAYS_NO_{}_M-1".format(table_name))-F.col("MAX_CONSEC_DAYS_NO_{}_M-2".format(table_name)))
        )
  
    return df

def create_basic_features(df,spark,table_name, agent_table,msisdn_3M, msisdn_2M, msisdn_1M, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1):
    """_summary_

    Args:
        df (_object_): _spark dataframe_
        spark (_object_): _spark configuration_
        table_name (_string_): _table to create feature_
        agent_table (_object_): _Table_nba_nbo_
        msisdn_3M (_window_): _description_
        msisdn_2M (_window_): _description_
        msisdn_1M (_window_): _description_
        msisdn_Mminus3 (_window_): _description_
        msisdn_Mminus2 (_window_): _description_
        msisdn_Mminus1 (_window_): _description_

    Returns:
        _type_: _description_
    """
    # TODO add option to add in or out to table_name
    # if spec:
        # table_name = '{}_{}'.format(table_name,spec)
    # create sum, avg and evolution of features data for volume and number of days
    for sum_type,sum_value in agent_table.FEATURE_TABLE_SUM[table_name].items():
        for col_feature in sum_value:
            print('Create features {} for table {}'.format(sum_type,table_name))
            df = create_features_sum(df,table_name,col_feature,msisdn_1M,msisdn_2M,msisdn_3M,sum_type)
    
    # get msidn_base path preprocessed
    input_path_msisdn_base = '{}/year=*/month=*/day=*/*.parquet'.format(agent_table.TABLE_DICT['msisdn_base']['preprocessing'])
    # get df_activation_date from base
    df_ACTIV_date = df_activation_date(input_path_msisdn_base,spark) 
    df = add_activation_date(df,df_ACTIV_date)
    df = keep_only_rows_after_activation_date(df,'date')
        
    df = create_features_count_consec_days_without(df, table_name,msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)

    return df

def rename_msisdn_date_columns(df, col_MSISDN_ini, col_DATE_ini, col_MSISDN, col_DATE):
    
    df = (
        df.withColumnRenamed(col_MSISDN_ini, col_MSISDN)
        .withColumnRenamed(col_DATE_ini, col_DATE)
    )
    
    return df

def drop_temp_cols(df, initial_cols_to_drop):
    
    new_cols_to_drop = [x for x in df.columns if x.startswith("temp_")]
    cols_to_drop = initial_cols_to_drop + new_cols_to_drop
    
    # check if value is in df.columns
    for col in cols_to_drop:
        if col not in df.columns:
            cols_to_drop.remove(col)
    
    df = df.drop(*cols_to_drop)
     
    return df
