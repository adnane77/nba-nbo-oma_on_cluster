from conf import *
from utils import *

def split_into_TG_CG(df, prop_TG):

    # Create the list of control and target msisdn
    msisdn = df.select(F.col("msisdn")).distinct().collect()
    rd.shuffle(msisdn)
    threshold = int(len(msisdn)*prop_TG)
    target_msisdn = msisdn[:threshold]
    control_msisdn = msisdn[threshold:]

    # Create table with the lists of target and control MSISDNs
    column = ["msisdn"]
    target_msisdn = spark.createDataFrame(data=target_msisdn, schema = column)
    target_group = target_msisdn.withColumn("group", F.lit("Target"))
    control_msisdn = spark.createDataFrame(data=control_msisdn, schema = column)
    control_group = control_msisdn.withColumn("group", F.lit("Control"))
    
    return target_group, control_group

def main(initial_path_CG_TG, prop_TG, CG_TG_path):
    
    # Load table
    df = spark.read.parquet(initial_path_CG_TG)

    # Keep only active customers
    cols_to_select = ["msisdn"]
    statuses_to_keep = ["ACTIV", "REHAB_S01", "REHAB_S03"]
    df = df.filter(F.col('status').isin(statuses_to_keep)).select(cols_to_select).distinct()

    # Perform initial split
    print("Performing initial split ...")
    tg, cg = split_into_TG_CG(df, prop_TG)
    control_target_split = tg.union(cg)
    print("Saving initial split ...")
    control_target_split.write.format("parquet").mode("overwrite").option("path", CG_TG_path).save()

# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~    
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")

    print('cg-tg-assignment-ini.py launched!')
    main(initial_path_CG_TG, prop_TG, CG_TG_path)