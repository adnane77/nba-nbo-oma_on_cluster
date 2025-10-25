# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
from conf import *
from utils import *
from conf_class import Table_nba_nbo
subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'xgboost==1.6.2'])

# FUNCTIONS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def load_dataset_for_prediction(path_df_prediction):

    fs = gcsfs.GCSFileSystem()
    files = ["gs://" + path for path in fs.glob(path_df_prediction + "/part-*")]
    prediction_ds = pq.ParquetDataset(files, filesystem=fs)
    df = prediction_ds.read().to_pandas()
    # prediction_ds = ds.dataset(path_df_prediction)
    # df = prediction_ds.to_table().to_pandas()
    df = df.set_index("msisdn")
    del prediction_ds
    
    return df
# TODO exclude plan at preprocessing of base ??
def filter_plan_to_exclude(df,spark,agent_table):

    # plan to exclude TODO to automate reading of plan from sc_dict with dict is updated
    plan_dar_box = [620,723,724,725,736,549,548,727,791,758,783]
    plan_to_exclude = [490,621]
    plan_yoxo = [792,763,793,762,781,764,794]
    
    # get sc_change df with all code_plan for each msisdn
    path_sc_change = agent_table.TABLE_DICT['sc_merge']['preprocessing']
    # path_sc_change = 'gs://nba-nbo-use-cases-prod/campaign-1/preproc/sc_merge/final.parquet/'
    sc_change = spark.read.parquet(path_sc_change)

    # get last_code_plan for each msisdn
    window_spec =  Window().partitionBy("msisdn").orderBy(F.col("date"))
    df_last_plan  = sc_change.withColumn("last_code_plan", F.last(F.col("code_plan")).over(window=window_spec))
    df_last_plan = df_last_plan.select('msisdn','last_code_plan').dropDuplicates()
    
    # get msisdn to exclude as a list     
    df_last_plan = df_last_plan.filter(F.col('last_code_plan').isin(plan_yoxo+plan_to_exclude+plan_dar_box)).drop('last_code_plan')
    msisdn_to_exclude = list(df_last_plan.toPandas()['msisdn'])
    
    # exclude them from df
    # df = df[~df['msisdn'].isin(msisdn_to_exclude)]
    # df = df[~df.index.isin(msisdn_to_exclude)].set_index('msisdn')
    df = df[~df.index.isin(msisdn_to_exclude)]
    return df

def get_bill_1_or_18(df, days_till_next_bill_date):
    
    date_prediction = list(df['date'].unique())[0]
    next_billing_date = date_prediction + datetime.timedelta(days=days_till_next_bill_date)
    bill_1_or_18 = next_billing_date.day
    
    return bill_1_or_18

def keep_only_active_msisdns(df):
    
    activ_statuses = ["ACTIV", "REHAB_S01", "REHAB_S03"]
    df = df.loc[df["status"].isin(activ_statuses)]
    
    return df

def encode_features(df, discrete_features):
    
    for feature in discrete_features:
        # Method: One Hot Encoding
        one_hot = pd.get_dummies(df[feature])
        df = df.drop(feature,axis = 1)
        df = df.join(one_hot)
        
    return df

def keep_only_saved_columns(df, saved_columns):
    
    features_to_remove = []
    for col in list(df.columns):
        if col not in saved_columns:
            features_to_remove.append(col)
    df = df.drop(features_to_remove, axis=1)
    
    return df

def create_missing_columns(df, saved_columns):
    
    columns = list(df.columns)
    columns_to_create = []
    
    for col in saved_columns:
        if col not in columns:
            columns_to_create.append(col)
            
    for col in columns_to_create:
        df[col] = 0
        
    return df

def generate_prediction(df, model_weights):
    
    predictions = model_weights.predict_proba(df)[:,1]
    predictions = pd.DataFrame(predictions)
    predictions.columns = ["churn_score"]
    predictions["msisdn"] = df.index
    predictions = predictions[["msisdn", "churn_score"]]
    predictions = predictions.sort_values(by="churn_score", ascending=False).set_index("msisdn")
    
    return predictions

def get_cg_tg_group(predictions, CG_TG_path):
    
    cg_tg_df = spark.read.parquet(CG_TG_path)
    cg_tg_df = cg_tg_df.toPandas()
    predictions = predictions.merge(cg_tg_df, on="msisdn", how="left")
    
    return predictions

# MAIN ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def main(agent_table,path_cols_dtypes, 
path_model_weights, days_till_next_bill_date, 
max_pred_churn_dict,CG_TG_path, 
path_campaign_list_all, 
path_campaign_list_to_target, 
path_df_prediction):
    
    print("Loading model characteristics ...")
    cols_dtypes = pd.read_csv(path_cols_dtypes)
    fs = gcsfs.GCSFileSystem()
    model_weights = pickle.load(fs.open(path_model_weights, "rb"))
    
    print("Loading dataset for latest available date in merge_features ...")
    df = load_dataset_for_prediction(path_df_prediction)
    
    df = filter_plan_to_exclude(df,spark,agent_table)
    
    print("Keeping only rows related to customers with adequate billing date ...")
    bill_1_or_18 = get_bill_1_or_18(df, days_till_next_bill_date)
    df = df[df['bill']==bill_1_or_18]
    
    # TODO here add function that use feedback loop to exclude msisdn who were targeted last time in less then 3 month 
    
    print("Keeping only rows related to active customers ...")
    df = keep_only_active_msisdns(df)
    
    print("Encoding discrete features ...")
    discrete_features = ["plan_code", "mode_paiement"]
    df = encode_features(df, discrete_features)
    
    print("Deleting features that are not included in the features used for the model ...")
    saved_columns = list(cols_dtypes["index"])
    df = keep_only_saved_columns(df, saved_columns)
    
    print("Creating columns filled with 0 for features that were included in model but not in prediction dataset (due to encoding) ...")
    df = create_missing_columns(df, saved_columns)

    print("Generating prediction ...")
    predictions = generate_prediction(df, model_weights)

    # TODO uncoment following used for testing duplicate
    # predictions.to_csv('gs://nba-nbo-testing/campaign/prediction.csv')
    # print("Get group from CG_TG table ...")
    predictions = get_cg_tg_group(predictions, CG_TG_path)    
    
    print("Saving all predictions ...")
    predictions.to_csv(path_campaign_list_all)
    
    print("Keeping only top X predictions among TG (depending on max_pred_churn_dict in conf.py) ...")
    predictions = predictions[predictions['group']=='Target']
    max_pred_churn = max_pred_churn_dict[bill_1_or_18]
    predictions = predictions.head(max_pred_churn)
    
    print("Saving top X predictions among TG ...")
    predictions.to_csv(path_campaign_list_to_target)
    
    print("DONE!")
    
    
# LAUNCH ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~    
if __name__ == "__main__":

    spark = create_spark_session("process_OMA")
    
    prediction_date = datetime.date(2023,4,21)
    
    agent_table = Table_nba_nbo(prediction_date)
    
    path_df_prediction = '{}final/year={}/month={}/day={}'.format(agent_table.GCP_PATH['merge_features']['path'],
    agent_table.extraction_date.year,
    agent_table.extraction_date.month,
    agent_table.extraction_date.day)
    
    billing_date = agent_table.extraction_date + datetime.timedelta(10)
    
    path_campaign_list_all = "gs://nba-nbo-use-cases-prod/campaign-1/{}-{}-{}/list_pseudonymized_all.csv".format(billing_date.year,billing_date.month,billing_date.day)
    path_campaign_list_to_target = "gs://nba-nbo-use-cases-prod/campaign-1/{}-{}-{}/list_pseudonymized_to_target.csv".format(billing_date.year,billing_date.month,billing_date.day)
    
    print('predict_churn.py launched!')
    main(agent_table,path_cols_dtypes, path_model_weights, days_till_next_bill_date, max_pred_churn_dict,
         CG_TG_path, path_campaign_list_all, path_campaign_list_to_target, path_df_prediction)