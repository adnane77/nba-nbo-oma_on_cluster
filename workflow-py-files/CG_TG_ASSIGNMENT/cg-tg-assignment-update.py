from conf import *
from utils import *
from conf_class import Table_nba_nbo

def get_new_msisdn(df, control_target_split):
    # First, create a dataframe with the new msisdn that entered the database since the last date
    former_msisdn = control_target_split.select(F.col("msisdn"), F.col("group")).withColumnRenamed("msisdn", "msisdn_old")
    condition = [(former_msisdn["msisdn_old"] == df["msisdn"])]
    new_msisdn = df.join(former_msisdn, on=condition, how="left")
    new_msisdn = new_msisdn.filter(F.col("msisdn_old").isNull()).drop("msisdn_old")
    
    return new_msisdn

def get_info_previous_split(control_target_split):
    
    control_group_past = control_target_split.where(F.col("group")=="Control").select(F.col("msisdn"), F.col("group")).withColumnRenamed("msisdn", "msisdn_control")
    target_group_past = control_target_split.where(F.col("group")=="Target").select(F.col("msisdn"), F.col("group")).withColumnRenamed("msisdn", "msisdn_target")
    
    return control_group_past, target_group_past

def apply_info_previous_split(df, control_group_past, target_group_past):
    
    condition = [(control_group_past["msisdn_control"] == df["msisdn"])]
    control_group = df.join(control_group_past, on=condition, how='left').na.drop(subset=["msisdn_control"]).drop("msisdn_control")
    
    condition = [(target_group_past["msisdn_target"] == df["msisdn"])]
    target_group = df.join(target_group_past, on=condition, how='left').na.drop(subset=["msisdn_target"]).drop("msisdn_target")
    
    return control_group, target_group
    
def split_into_TG_CG_update_step_1(df, prop_TG, CG_TG_path):
    
    # Read previous table with CG and TG
    control_target_split = spark.read.parquet(CG_TG_path)
        
    # Identify the new MSISDNs (those who weren't in the previous table)
    new_msisdn = get_new_msisdn(df, control_target_split)
    new_msisdn_list = new_msisdn.select(F.col("msisdn")).distinct().collect()
    rd.shuffle(new_msisdn_list)
    
    # Initialize CG and TG with MSISDNs that were referenced before
    control_group_past, target_group_past = get_info_previous_split(control_target_split)
    
    # Create CG and TG from previously referenced MSISDNs that are still present in the new table
    control_group, target_group = apply_info_previous_split(df, control_group_past, target_group_past)
    
    # Compute proportion of TG on MSISDNs inherited from previous table
    nb_control = control_group.count()
    nb_target = target_group.count()
    prop = nb_target/(nb_target+nb_control)
    
    if prop < prop_TG:
        # Number of MSISDNs to add to the TG to rebalance the split
        X = int(((prop_TG-1)*nb_target + prop_TG*nb_control)/(1 - prop_TG))
        group_name = "Target"
    else:
        # Number of MSISDNs to add to CG to rebalance the split
        X = int(((1-prop_TG)*(nb_control+nb_target)-nb_control)/prop_TG)
        group_name = "Control"
    
    # TODO add if prop > prop_TG

    # Capped X with length of remaining MSISDNs to assign
    capped_X = min(X,len(new_msisdn_list))
    
    if len(new_msisdn_list) > 0:
        
        # Select capped_X MSISDNs and assign them to CG or TG depending on prop vs. prop_TG
        msisdn_to_add = spark.createDataFrame(data=new_msisdn_list[:capped_X], schema = ["msisdn"])
        msisdn_to_add = msisdn_to_add.withColumn("group", F.lit(group_name))
        print("Saving new split, step 1 ...")
        msisdn_to_add.write.format("parquet").mode("append").option("path", CG_TG_path).save()
    
    return new_msisdn_list, capped_X

def split_into_TG_CG_update_step_2(prop_TG, new_msisdn_list, capped_X, CG_TG_path):
            
    # Remove MSISDNs that were already added from the list and create two dataframes with the remaining
    # new MSISDNs : one to complete the TG and another to complete the CG
    del new_msisdn_list[:capped_X]

    # If there are still some new msisdn remaining, we reallocate them in the good proportions
    if len(new_msisdn_list)>0:
        
        threshold = int(prop_TG*len(new_msisdn_list))
        
        msisdn_to_add_target = spark.createDataFrame(data=new_msisdn_list[:threshold], schema = ["msisdn"])
        msisdn_to_add_target = msisdn_to_add_target.withColumn("group", F.lit("Target"))

        msisdn_to_add_control = spark.createDataFrame(data=new_msisdn_list[threshold:], schema = ["msisdn"])
        msisdn_to_add_control = msisdn_to_add_control.withColumn("group", F.lit("Control"))
        
        control_target_split = msisdn_to_add_target.union(msisdn_to_add_control)
        print("Saving new split, step 2 ...")
        control_target_split.write.format("parquet").mode("append").option("path", CG_TG_path).save()

def main(path_df_prediction, prop_TG, CG_TG_path):
    
    # Load table
    df = spark.read.parquet(path_df_prediction)

    # Keep only active customers
    cols_to_select = ["msisdn"]
    status_to_keep = ["ACTIV", "REHAB_S01", "REHAB_S03"]
    df = df.filter(F.col('status').isin(status_to_keep)).select(cols_to_select).distinct()

    # Update
    print("Performing assignment update ...")
    new_msisdn_list, capped_X = split_into_TG_CG_update_step_1(df, prop_TG, CG_TG_path)
    split_into_TG_CG_update_step_2(prop_TG, new_msisdn_list, capped_X, CG_TG_path)

# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~    
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")

    agent_table = Table_nba_nbo()
    
    path_df_prediction = '{}final/year={}/month={}/day={}'.format(agent_table.GCP_PATH['merge_features']['path'],agent_table.extraction_date.year,agent_table.extraction_date.month,agent_table.extraction_date.day)
    
    print('cg-tg-assignment-update.py launched!')
    main(path_df_prediction, prop_TG, CG_TG_path)