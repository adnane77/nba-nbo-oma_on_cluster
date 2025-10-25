#%%
from conf_class import Table_nba_nbo
import datetime
from utils import create_spark_session,df_activation_date, keep_only_rows_after_activation_date,drop_temp_cols, save_partition_parquet_by_date,add_activation_date
from pyspark.sql.window import Window
import pyspark.sql.functions as F
# %%
def add_activation_date(df, df_ACTIV_date):
    
    df = (
        df.join(
            df_ACTIV_date,
            [df.msisdn == df_ACTIV_date.msisdn],
            "left")
        .drop(df_ACTIV_date.msisdn)
    )
    
    return df
#%%
today_date = datetime.date(2022,10,4)
agent_table = Table_nba_nbo(today_date)
#%%
today_date
# %%
agent_table.extraction_date
#%%
table_name = 'traffic_data'
# %%
agent_table.preprocessing_interval_path_table(agent_table.extraction_date,100,table_name)
# %%

# %%
paths_prepropc_data = agent_table.TABLE_DICT[table_name]['preprocessing']
# %%
paths_prepropc_data = ['{}/*.parquet'.format(i) for i in paths_prepropc_data]
# %%
paths_prepropc_data
#%%
paths_prepropc_data = [
    'gs://nba-nbo-preprocessing/traffic_data/year=2022/month=10/day=*/*.parquet',
    'gs://nba-nbo-preprocessing/traffic_data/year=2022/month=9/day=*/*.parquet',
    'gs://nba-nbo-preprocessing/traffic_data/year=2022/month=8/day=*/*.parquet',
    'gs://nba-nbo-preprocessing/traffic_data/year=2022/month=7/day=*/*.parquet'
]
#%%
spark = create_spark_session('session-oma')
# %%
df = spark.read.parquet(*paths_prepropc_data) 
# %%
df = spark.read.parquet('gs://nba-nbo-preprocessing/traffic_data/year=2022/month=10/day=1/*.parquet')
#%%
df.show(5)

# %%
df_copy = df
# %%
def define_msisdn_window_past(col_MSISDN, col_DATE, num_days_start, num_days_end):

    days = lambda i: i * 86400

    msisdn_window = (
        Window()
        .partitionBy(F.col(col_MSISDN))
        .orderBy(F.col(col_DATE).cast('timestamp').cast('long'))
        .rangeBetween(-days(num_days_start), -days(num_days_end))
    )
  
    return msisdn_window

#%%
col_MSISDN = 'msisdn'
col_DATE = 'date' 
#%%
msisdn_3M = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 0)
msisdn_2M = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 0)
msisdn_1M = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
msisdn_Mminus3 = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 60)
msisdn_Mminus2 = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 30)
msisdn_Mminus1 = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
# %%
def create_features_sum(df,table_name,agent_table,msisdn_1M,msisdn_2M,msisdn_3M,sum_type):
    '''_summary_

    Args:
        agent_table (_type_): _description_
        table_name (_type_): _description_
        sum_type (_type_): _description_
        df (_type_): _description_
        msisdn_3M (_type_): _description_
        msisdn_2M (_type_): _description_
        msisdn_1M (_type_): _description_

    Returns:
        _type_: _description_
    '''

    # sum_type = agent_table.FEATURE_TABLE['functions']['sum']
    # TODO update colums value string instead of list
    col_feature = agent_table.FEATURE_TABLE_SUM[table_name][sum_type][0]
    if sum_type == 'IS_DAY_NO':
        print(col_feature)
        threshold = 0.001
        df = df.withColumn(
                "temp_IS_DAY_NO_{}".format(table_name),
                F.when((F.col(col_feature)<threshold) | (F.col(col_feature).isNull()),F.lit(1)).otherwise(0))
        col_feature = "temp_IS_DAY_NO_{}".format(table_name)                 
    df = (
        df.withColumn(
            'temp_{}_{}_3M'.format(sum_type,table_name.upper()),
            F.sum(F.col(col_feature)).over(msisdn_3M))
        .withColumn(
            'temp_{}_{}_2M'.format(sum_type,table_name.upper()),
            F.sum(F.col(col_feature)).over(msisdn_2M))
        .withColumn(
            'temp_{}_{}_1M'.format(sum_type,table_name.upper()),
            F.sum(F.col(col_feature)).over(msisdn_1M))
        .withColumn(
            'AVG_{}_{}_3M'.format(sum_type,table_name.upper()),
            F.col('temp_{}_{}_3M'.format(sum_type,table_name.upper()))/90)
        .withColumn(
            'AVG_{}_{}_2M'.format(sum_type,table_name.upper()),
            F.col('temp_{}_{}_2M'.format(sum_type,table_name.upper()))/60) 
        .withColumn(
            'AVG_{}_{}_1M'.format(sum_type,table_name.upper()),
            F.col('temp_{}_{}_1M'.format(sum_type,table_name.upper()))/30)
        .withColumn(
            'EVOL_AVG_{}_{}_2M-vs-3M'.format(sum_type,table_name.upper()),
            F.col('AVG_{}_{}_2M'.format(sum_type,table_name.upper())) - F.col('AVG_{}_{}_3M'.format(sum_type,table_name.upper())))
        .withColumn(
            'EVOL_AVG_{}_{}_1M-vs-2M'.format(sum_type,table_name.upper()),
            F.col('AVG_{}_{}_1M'.format(sum_type,table_name.upper())) - F.col('AVG_{}_{}_2M'.format(sum_type,table_name.upper())))
    )

    return df
# %%
def create_features_count_days_without(df,table_name,agent_table,msisdn_1M,msisdn_2M,msisdn_3M, threshold):
    
    # col_feature = 'volume_data'
    col_feature = agent_table.FEATURE_TABLE_SUM[table_name]['IS_DAY_NO'][0]    
    table_name = table_name.upper()
    
    df = (
        df.withColumn(
            "temp_IS_DAY_NO_{}".format(table_name),
            F.when((F.col(col_feature)<threshold) | (F.col(col_feature).isNull()),F.lit(1)).otherwise(0))
        .withColumn(
            "temp_DAYS_NO_{}_3M".format(table_name),
            F.sum(F.col("temp_IS_DAY_NO_{}".format(table_name))).over(msisdn_3M))
        .withColumn(
            "temp_DAYS_NO_{}_2M".format(table_name),
            F.sum(F.col("temp_IS_DAY_NO_{}".format(table_name))).over(msisdn_2M))
        .withColumn(
            "temp_DAYS_NO_{}_1M".format(table_name),
            F.sum(F.col("temp_IS_DAY_NO_{}".format(table_name))).over(msisdn_1M))
        .withColumn(
            "AVG_NO_{}_3M".format(table_name),
            F.col("temp_DAYS_NO_{}_3M".format(table_name))/90)
        .withColumn(
            "AVG_NO_{}_2M".format(table_name),
            F.col("temp_DAYS_NO_{}_2M".format(table_name))/60)
        .withColumn(
            "AVG_NO_{}_1M".format(table_name),
            F.col("temp_DAYS_NO_{}_1M".format(table_name))/30)
        .withColumn(
            "EVOL_AVG_DAYS_NO_{}_2M-vs-3M".format(table_name),
            F.col("AVG_NO_{}_2M".format(table_name))-F.col("AVG_NO_{}_3M".format(table_name)))
        .withColumn(
            "EVOL_AVG_DAYS_NO_{}_1M-vs-2M".format(table_name),
            F.col("AVG_NO_{}_1M".format(table_name))-F.col("AVG_NO_{}_2M".format(table_name)))
        )
  
    return df    
    # col_feature = agent_table.FEATURE_TABLE_SUM[table_name]['IS_DAY_NO'][0]

    # df = (
    #     df.withColumn(
    #         'temp_IS_DAY_NO_{}'.format(table_name.upper()),
    #         F.when((F.col(col_feature)<threshold) | (F.col(col_feature).isNull()),F.lit(1)).otherwise(0))
    #     .withColumn(
    #         'temp_DAYS_NO_{}_3M'.format(table_name.upper()),
    #         F.sum(F.col('temp_IS_DAY_NO_{}'.format(table_name.upper()))).over(msisdn_3M))
    #     .withColumn(
    #         'temp_DAYS_NO_{}_2M'.format(table_name.upper()),
    #         F.sum(F.col('temp_IS_DAY_NO_{}'.format(table_name.upper()))).over(msisdn_2M))
    #     .withColumn(
    #         'temp_DAYS_NO_{}_1M',
    #         F.sum(F.col('temp_IS_DAY_NO_{}'.format(table_name.upper()))).over(msisdn_1M))
    #     .withColumn(
    #         'AVG_{}_3M'.format(table_name.upper()),
    #         F.col('temp_DAYS_NO_{}_3M'.format(table_name.upper()))/90)
    #     .withColumn(
    #         'AVG_{}_2M'.format(table_name.upper()),
    #         F.col('temp_DAYS_NO_{}_2M'.format(table_name.upper()))/60)
    #     .withColumn(
    #         'AVG_{}_1M'.format(table_name.upper()),
    #         F.col('temp_DAYS_NO_{}_1M'.format(table_name.upper()))/30)
    #     .withColumn(
    #         'EVOL_AVG_DAYS_NO_{}_2M-vs-3M'.format(table_name.upper()),
    #         F.col('AVG_{}_2M')-F.col('AVG_{}_3M'.format(table_name.upper())))
    #     .withColumn(
    #         'EVOL_AVG_DAYS_NO_{}_1M-vs-2M'.format(table_name.upper()),
    #         F.col('AVG_{}_1M')-F.col('AVG_{}_2M'.format(table_name.upper())))
    # )
    
    # return df
#%%
def create_features_count_consec_days_without(df,table_name,col_MSISDN, col_DATE, msisdn_Mminus1, msisdn_Mminus2, msisdn_Mminus3):

    table_name = table_name.upper()
    
    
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
  
    # df = (
    #     df.withColumn(
    #         'temp_start_streak',
    #         F.when(F.col('temp_IS_DAY_NO_{}'.format(table_name.upper())) != F.lead('temp_IS_DAY_NO_{}'.format(table_name.upper()), -1).over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)), 1).otherwise(0))
    #     .withColumn(
    #         'temp_streak_id',
    #         F.sum('temp_start_streak').over(Window.partitionBy(col_MSISDN).orderBy(col_DATE)))
    #     .withColumn(
    #         'temp_streak_counter',
    #         F.row_number().over(Window.partitionBy([c for c in [col_MSISDN, 'temp_streak_id']]).orderBy(col_DATE)))
    #     .withColumn(
    #          'temp_streak_counter_0',
    #          F.col('temp_streak_counter')*F.col('temp_IS_DAY_NO_{}'.format(table_name.upper())))
    #     .withColumn(
    #          'MAX_CONSEC_DAYS_NO_{}_M-3'.format(table_name.upper()),
    #          F.max('temp_streak_counter_0').over(msisdn_Mminus3))
    #     .withColumn(
    #          'MAX_CONSEC_DAYS_NO_{}_M-2'.format(table_name.upper()),
    #          F.max('temp_streak_counter_0').over(msisdn_Mminus2))
    #     .withColumn(
    #          'MAX_CONSEC_DAYS_NO_{}_M-1'.format(table_name.upper()),
    #          F.max('temp_streak_counter_0').over(msisdn_Mminus1))
    #     .withColumn(
    #         'EVOL_MAX_CONSEC_DAYS_NO_{}_M-2_vs_M-3'.format(table_name.upper()),
    #         F.col('MAX_CONSEC_DAYS_NO_{}_M-2'.format(table_name.upper()))-F.col('MAX_CONSEC_DAYS_NO_{}_M-3'.format(table_name.upper())))
    #     .withColumn(
    #         'EVOL_MAX_CONSEC_DAYS_NO_{}_M-1_vs_M-2'.format(table_name.upper()),
    #         F.col('MAX_CONSEC_DAYS_NO_{}_M-1'.format(table_name.upper()))-F.col('MAX_CONSEC_DAYS_NO_{}_M-2'.format(table_name.upper())))
    #     )
  
    # return df
#%%
def create_basic_features(df,table_name, agent_table,msisdn_3M, msisdn_2M, msisdn_1M, col_feature,threshold, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1):
    
    # TODO add option to add in or out to table_name
    # if spec:
        # table_name = '{}_{}'.format(table_name,spec)
    df = create_features_sum(agent_table,table_name,col_feature,df,msisdn_3M,msisdn_2M,msisdn_1M)
    df = create_features_count_days_without(df,table_name, agent_table,msisdn_3M, msisdn_2M, msisdn_1M, threshold)
    
    # add activation date
    # keep only row afte activation date 

    
    df = create_features_count_consec_days_without(col_MSISDN, col_DATE, df, msisdn_Mminus3, msisdn_Mminus2, msisdn_Mminus1)
    
    
    
    return df

#%%
def create_features_out_vs_in(agent_table,df,table_name):

    col_feature = agent_table.FEATURE_TABLE[table_name]['functions']['sum']
    
    
    df = (
        df.withColumn(
            "AVG_{}_{}_OUT_vs_IN_3M".format(col_feature,table_name.upper()),
            F.col("AVG_{}_{}_OUT_3M".format(col_feature,table_name.upper())) - F.col("AVG_{}_{}_IN_3M".format(col_feature,table_name.upper())))
        .withColumn(
            "AVG_{}_{}_OUT_vs_IN_2M".format(col_feature,table_name.upper()),
            F.col("AVG_{}_{}_OUT_2M".format(col_feature,table_name.upper())) - F.col("AVG_{}_{}_IN_2M".format(col_feature,table_name.upper())))
        .withColumn(
            "AVG_{}_{}_OUT_vs_IN_1M".format(col_feature,table_name.upper()),
            F.col("AVG_{}_{}_OUT_1M".format(col_feature,table_name.upper())) - F.col("AVG_{}_{}_IN_1M".format(col_feature,table_name.upper())))
        .withColumn(
            "EVOL_AVG_{}_{}_OUT_vs_IN_2M_vs_3M".format(col_feature,table_name.upper()),
            F.col("AVG_{}_{}_OUT_vs_IN_2M".format(col_feature,table_name.upper())) - F.col("AVG_{}_{}_OUT_vs_IN_3M".format(col_feature,table_name.upper())))
        .withColumn(
            "EVOL_AVG_{}_{}_OUT_vs_IN_1M_vs_2M".format(col_feature,table_name.upper()),
            F.col("AVG_{}_{}_OUT_vs_IN_1M".format(col_feature,table_name.upper())) - F.col("AVG_{}_{}_OUT_vs_IN_2M".format(col_feature,table_name.upper())))
    )
  
    return df
#%%
def main():
    
    # create basic feature
    
    # TODO add columns to drop to conf_class
    # TODO add drop temp here because columns are not drop at the same for all table (Attention voice_in voice_out)
    pass
#%%
spark = create_spark_session('session-oma')

col_MSISDN = 'msisdn'
col_DATE = 'date' 
# Define windows TODO to add to a dict in conf_class in init de la class generate windows
msisdn_3M = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 0)
msisdn_2M = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 0)
msisdn_1M = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)
msisdn_Mminus3 = define_msisdn_window_past(col_MSISDN, col_DATE, 90, 60)
msisdn_Mminus2 = define_msisdn_window_past(col_MSISDN, col_DATE, 60, 30)
msisdn_Mminus1 = define_msisdn_window_past(col_MSISDN, col_DATE, 30, 0)

today_date = datetime.date(2022,10,4)
agent_table = Table_nba_nbo(today_date)
#%%
today_date
# %%
agent_table.extraction_date
#%%
table_name = 'traffic_data'
# Define observation days to get only news days needed to create features
interval_preproc = 100
threshold = 0.001
# find paths
agent_table.preprocessing_interval_path_table(agent_table.extraction_date,interval_preproc,table_name)
#TODO add /*.parquet to function 
paths_prepropc_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['preprocessing']]
# %% read dataframe
paths_prepropc_data
#%%
df = spark.read.parquet(*paths_prepropc_data) 
#%%
df_copy = df
#%%
df = df_copy
#%%
df.show(5)
#%%
df.printSchema()
# %%  create sum, avg and evolution of features data for volume and number of days
for sum_type in agent_table.FEATURE_TABLE_SUM[table_name].keys():
    print('Create features {} for table {}'.format(sum_type,table_name))
    df = create_features_sum(df,table_name,agent_table,msisdn_1M,msisdn_2M,msisdn_3M,sum_type)

#%% get msidn_base path preprocessed
input_path_msisdn_base = '{}/year=*/month=*/day=*/*.parquet'.format(agent_table.TABLE_DICT['msisdn_base']['preprocessing'])

# %% get df_activation_date from base
df_ACTIV_date = df_activation_date(input_path_msisdn_base,spark) 
# %%
df = add_activation_date(df,df_ACTIV_date)
#%%
df = keep_only_rows_after_activation_date(df,col_DATE)
# %%
df_copy_2 = df
#%%
df = df_copy_2
# %%
df = create_features_count_consec_days_without(df, table_name,col_MSISDN,col_DATE,msisdn_Mminus1,msisdn_Mminus2,msisdn_Mminus3)
# %% drop temp columns and initial columns to drop
df = drop_temp_cols(df,agent_table.TABLE_DICT[table_name]['drop_columns'])

# %%
df.printSchema()
#%%
agent_table.TABLE_DICT[table_name]['features-engineering']
# %%
save_partition_parquet_by_date(df,agent_table.TABLE_DICT[table_name]['features-engineering'],'date','append')
# %%
from pyspark.sql import SparkSession
def create_spark_session_overwrite(process_name):
    """Create spark session to be able to use spark object and functions

    Args:
        process_name (string): name of session to create

    Returns:
        object: spark object
    """
    spark = SparkSession.builder.appName(process_name).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "GMT+3")
    spark.conf.set("spark.sql.parquet.enableVectorizedReader", "false")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode","dynamic")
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
# %%
agent_table.create_interval_path(today_date,30,'features-engineering',table_name)
# %%
spark_over = create_spark_session_overwrite('overwrite-new-data')
# %%
paths_features_data = ['{}/*.parquet'.format(i) for i in agent_table.TABLE_DICT[table_name]['features-engineering']]
# %% read dataframe
paths_features_data
#%%
spark.conf.set("spark.sql.sources.partitionOverwriteMode","dynamic")
#%%
df_test = spark.read.parquet(*paths_features_data) 

# %%
df_test.printSchema()
# %%
save_partition_parquet_by_date(df_test,agent_table.TABLE_DICT[table_name]['features-engineering'],'date','overwrite')
# %%
df.write.partitionBy('dt').mode('overwrite').format('parquet').option(
    "partitionOverwriteMode", "dynamic").save(path)