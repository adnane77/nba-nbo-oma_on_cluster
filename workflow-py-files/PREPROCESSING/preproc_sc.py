#%%
from utils import create_spark_session, save_partition_parquet_by_date, preproccesing_basic_table,generate_series_dates_between,get_last_table_extract,w_unbounded_preceding_v1,w_unbounded_following
from pyspark.sql.types import *
from conf_class import Table_nba_nbo
import datetime
import pyspark.sql.functions as F
from pyspark.sql.window import Window

#%%
def rename_columns_sc_change(df):
    
    df = (
        df.withColumnRenamed('cuse_cust_id', 'cust_id')
        # .withColumnRenamed('date_changement', 'date') date is taking care of inside of preproc function
        .withColumnRenamed('ancien_plan', 'origin_code')
        .withColumnRenamed('ancien_plan_tarifaire', 'origin_name')
        .withColumnRenamed('nouveau_plan', 'new_code')
        .withColumnRenamed('nouveau_plan_tarifaire', 'new_name')
)
    
    return df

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

def preproc_sc_change(agent_table,spark):
    table_name ='sc_change'
    print('Preprocessin table : {} '.format(table_name))
    # get table schame
    table_schema = agent_table.get_table_schema(table_name)
    # find raw data path
    df = spark.read.option("header",True).option("delimiter", agent_table.TABLE_DICT[table_name]['csv_delimiter']).schema(table_schema).csv(agent_table.TABLE_DICT[table_name]['raw-data'])
    # renaming columns
    df = rename_columns_sc_change(df)
    df = df.withColumn("is_day_sc_change", F.lit(1)) # column filled with 1 added for future switch to base format
    # preprocess table with basic transformation
    df = preproccesing_basic_table(agent_table,table_name,spark,df)
    # TODO see if need to save
    # save_partition_parquet_by_date(df,spark,agent_table.TABLE_DICT[table_name]['preprocessing'],'date',saving_mode='append')
    # print('{} saved partition by date into {}'.format(table_name,agent_table.TABLE_DICT[table_name]['preprocessing']))
    
    return df
    
def preproc_sc_complement(agent_table,spark):
    table_name = 'sc_complement'
    print('Preprocessin table : {} '.format(table_name))    
    # find table schema and read csv file from last extracted files
    table_schema = agent_table.get_table_schema(table_name)
    df = spark.read.option("header",True).option("delimiter", agent_table.TABLE_DICT[table_name]['csv_delimiter']).schema(table_schema).csv(agent_table.TABLE_DICT[table_name]['raw-data'])

    # excluding non-valid code plans
    df = df.filter(~F.col('code_plan').rlike('[A-Za-z]'))

    # find extraction period
    min_date = datetime.datetime.strptime(get_last_table_extract(agent_table.GCP_PATH['raw-data']['path'],'sc_change',agent_table.extraction_date).split('_')[0],'%Y%m%d')
    max_date = agent_table.extraction_date
    # max_date = datetime.datetime.strptime(get_last_table_extract(agent_table.GCP_PATH['raw-data']['path'],table_name,agent_table.extraction_date).split('_')[1],'%Y%m%d')
    # convert to base format
    df = convert_to_base_wo_date(df,min_date,max_date)

    return df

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

def preproc_sc_merge(agent_table,change_df,complement_df):
    
    table_name = 'sc_merge'
    col_MSISDN = next(iter(agent_table.TABLE_DICT[table_name]['struct_type']))
    col_DATE = agent_table.TABLE_DICT[table_name]['date_column'] 
    # 0. MERGING SC_COMPLEMENT AND SC_CHANGE
    print("0. MERGING SC_COMPLEMENT AND SC_CHANGE ~~~~~~")
    df = merge_sc_complement_and_sc_change(complement_df, change_df, col_MSISDN, col_DATE)
    
    # 1. COMPUTING ACTIVE PLAN FOR EACH MSISDN/DATE PAIR
    print("1. COMPUTING ACTIVE PLAN FOR EACH MSISDN/DATE PAIR ~~~~~~")
    df = add_columns_sc_preproc(df, col_MSISDN, col_DATE)    
    print("2. SAVING TO PARQUET ~~~~~~")
    
    save_partition_parquet_by_date(df,spark,agent_table.TABLE_DICT[table_name]['preprocessing'],'date',saving_mode='append')    
    print('{} saved partition by date into {}'.format(table_name,agent_table.TABLE_DICT[table_name]['preprocessing']))

#%%

def main(agent_table):
    change_df = preproc_sc_change(agent_table,spark)      
    complement_df = preproc_sc_complement(agent_table,spark)
    preproc_sc_merge(agent_table,change_df,complement_df) 

#%%
if __name__ == '__main__':
    # create spark session
    spark = create_spark_session('preprocessing-oma')
    # define var today_date if extraction date is different than yesterday-> put it as args when Table_nba_nbo is declared : agent_table = Table_nba_nbo(today_date)
    # create object table to access all path for each table
    agent_table = Table_nba_nbo()
    # add last exrtacted files to all raw-data path inside of agent_table.TABLE_DICT
    agent_table.add_last_extract_file_path
    # Preprocessing table sc_change and sc_complement
    main(agent_table)
#%%
