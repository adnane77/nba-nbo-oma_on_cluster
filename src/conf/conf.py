# IMPORTS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
import pandas as pd
import numpy as np
import pyspark.sql.functions as F
import datetime
from pyspark.sql.functions import col
from pyspark.sql.window import Window
from pyspark.sql import SparkSession
from pyspark.sql.functions import array, date_add, lit, expr
from pyspark.sql.types import *
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from functools import reduce
import random as rd
import sys
import os
import inspect
import subprocess
import pickle


#import gcsfs

# PREPROCESSING ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def generate_preproc_path_ini(source_table_name, step):
    return f"/user/op_user1/churn/data/nba-nbo-use-cases-prod/campaign-1/preproc/{source_table_name}/{str(step)}.parquet"


def generate_parquet_path_post_chunks_ini(x, i, source_table_name):
    return generate_preproc_path_ini(source_table_name, step=0) + f"/path_{str(x)}/chunk_{str(i)}"


#_______ MSISDN_BASE
# input_path_preproc_msisdn_base = 'gs://nba-nbo-raw-data/msisdn_base/20221022.csv'
# input_path_preproc_msisdn_base = 'gs://nba-nbo-raw-data/msisdn_base/20221108.csv'
input_path_preproc_msisdn_base = '/user/op_user1/churn/data/nba-nbo-raw-data/msisdn_base/20221121.csv'
#________ VOICE_IN
list_months_traffic_voice_in_ini_1 = ['202107', '202108', '202109', '202110', '202111', '202112',
                                      '202201', '202202', '202203', '202204', '202205', '202206']
list_paths_traffic_voice_in_ini_2 = ["/user/op_user1/churn/data/mor-datasqaud/data/voix_in_20220916.csv",
                                     "/user/op_user1/churn/data/nba-nbo-raw-data/traffic_voice_in/20220915_20221002.csv",
                                     "/user/op_user1/churn/data/nba-nbo-raw-data/traffic_voice_in/20221003_20221022.csv",
                                     '/user/op_user1/churn/data/nba-nbo-raw-data/traffic_voice_in/20221023_20221108.csv',
                                     '/user/op_user1/churn/data/nba-nbo-raw-data/traffic_voice_in/20221109_20221121.csv'
                                     ]


def generate_input_paths_traffic_voice_in_ini(list_months_traffic_voice_in_ini_1,
                                              list_paths_traffic_voice_in_ini_2):
    list_paths_traffic_voice_in_ini = []
    for month in list_months_traffic_voice_in_ini_1:
        list_paths_traffic_voice_in_ini.append(f"/user/op_user1/churn/data/mor-datasqaud/data/nba_voix_in_in_{month}.csv")
    for path in list_paths_traffic_voice_in_ini_2:
        list_paths_traffic_voice_in_ini.append(path)

    return list_paths_traffic_voice_in_ini


cols_int_traffic_voice_in_ini = ['NBRE_ORANGE_MOBILE', 'NBRE_ORANGE_FIXE',
                                 'NBRE_IAM_MOBILE', 'NBRE_IAM_FIXE', 'NBRE_INWI_MOBILE',
                                 'NBRE_INWI_FIXE', 'NBRE_INTER', 'SECONDES_ORANGE_MOBILE',
                                 'SECONDES_ORANGE_FIXE', 'SECONDES_IAM_MOBILE', 'SECONDES_IAM_FIXE',
                                 'SECONDES_INWI_MOBILE', 'SECONDES_INWI_FIXE', 'SECONDES_INTER']

#________ VOICE_OUT
list_months_traffic_voice_out_ini_1 = ['062022', '8_7_6', '11_10_09', '2_1_12', '5_4_3', '20220719']
list_paths_traffic_voice_out_ini_2 = ["/user/op_user1/churn/data/mor-datasqaud/data/voix_out_20220916.csv",
                                      "/user/op_user1/churn/data/nba-nbo-raw-data/traffic_voice_out/20220915_20221002.csv",
                                      "/user/op_user1/churn/data/nba-nbo-raw-data/traffic_voice_out/20221003_20221022.csv",
                                      '/user/op_user1/churn/data/nba-nbo-raw-data/traffic_voice_out/20221023_20221108.csv',
                                      '/user/op_user1/churn/data/nba-nbo-raw-data/traffic_voice_out/20221109_20221121.csv'
                                      ]


def generate_input_paths_traffic_voice_out_ini(list_months_traffic_voice_out_ini_1,
                                               list_paths_traffic_voice_out_ini_2):
    list_paths_traffic_voice_out_ini = []
    for month in list_months_traffic_voice_out_ini_1:
        list_paths_traffic_voice_out_ini.append(f"/user/op_user1/churn/data/mor-datasqaud/data/trafic_out_{month}.csv")
    for path in list_paths_traffic_voice_out_ini_2:
        list_paths_traffic_voice_out_ini.append(path)

    return list_paths_traffic_voice_out_ini


cols_int_traffic_voice_out_ini = ['msisdn', 'count_call_out_orange_mobile',
                                  'count_call_out_iam_mobile', 'count_call_out_iam_fixe',
                                  'COUNT_CALL_OUT_INWI_MOBILE', 'COUNT_CALL_OUT_INWI_FIXE',
                                  'COUNT_CALL_OUT_INTERNATIONAL', 'COUNT_CALL_OUT_AUTRE',
                                  'DUR_CALL_OUT_ORANGE_MOBILE', 'DUR_CALL_OUT_ORANGE_FIXE',
                                  'DUR_CALL_OUT_IAM_MOBILE', 'DUR_CALL_OUT_IAM_FIXE',
                                  'DUR_CALL_OUT_INWI_MOBILE', 'DUR_CALL_OUT_INWI_FIXE',
                                  'DUR_CALL_OUT_INTERNATIONAL', 'DUR_CALL_OUT_AUTRE']

#________ SMS
list_months_traffic_sms_ini_1 = [i for i in range(0, 12)]
list_paths_traffic_sms_ini_2 = ["/user/op_user1/churn/data/mor-datasqaud/data/nba_sms_20220916.csv",
                                "/user/op_user1/churn/data/nba-nbo-raw-data/traffic_sms/20220915_20221002.csv",
                                "/user/op_user1/churn/data/nba-nbo-raw-data/traffic_sms/20221003_20221022.csv",
                                '/user/op_user1/churn/data/nba-nbo-raw-data/traffic_sms/20221023_20221108.csv',
                                '/user/op_user1/churn/data/nba-nbo-raw-data/traffic_sms/20221109_20221121.csv'
                                ]


def generate_input_paths_traffic_sms_ini(list_months_traffic_sms_ini_1,
                                         list_paths_traffic_sms_ini_2):
    list_paths_traffic_sms_ini = []
    for month in list_months_traffic_sms_ini_1:
        list_paths_traffic_sms_ini.append(f"/user/op_user1/churn/data/mor-datasqaud/data/nba_sms_in_{month}.csv")
    for path in list_paths_traffic_sms_ini_2:
        list_paths_traffic_sms_ini.append(path)

    return list_paths_traffic_sms_ini


cols_int_traffic_sms_ini = ['MSISDN', 'NBR_OUT', 'NBR_IN']

#________ DATA
list_months_traffic_data_ini_1 = ['202107', '202108', '202109', '202110', '202111', '202112',
                                  '202201', '202202', '202203', '202204', '202205', '202206']
list_paths_traffic_data_ini_2 = ["/user/op_user1/churn/data/mor-datasqaud/data/trafic_data_20220916.csv",
                                 "/user/op_user1/churn/data/nba-nbo-raw-data/traffic_data/20220915_20221002.csv",
                                 "/user/op_user1/churn/data/nba-nbo-raw-data/traffic_data/20221003_20221022.csv",
                                 '/user/op_user1/churn/data/nba-nbo-raw-data/traffic_data/20221023_20221108.csv',
                                 '/user/op_user1/churn/data/nba-nbo-raw-data/traffic_data/20221109_20221121.csv'
                                 ]


def generate_input_paths_traffic_data_ini(list_months_traffic_data_ini_1,
                                          list_paths_traffic_data_ini_2):
    list_paths_traffic_data_ini = []
    for month in list_months_traffic_data_ini_1:
        list_paths_traffic_data_ini.append(f"/user/op_user1/churn/data/mor-datasqaud/data/trafic_data_{month}.csv")
    for path in list_paths_traffic_data_ini_2:
        list_paths_traffic_data_ini.append(path)

    return list_paths_traffic_data_ini


cols_int_traffic_data_ini = ['msisdn']

#________ REFILL
input_paths_refill_ini = ['/user/op_user1/churn/data/mor-datasqaud/data/recharge_12.csv',
                          '/user/op_user1/churn/data/mor-datasqaud/data/recharge_202205.csv',
                          '/user/op_user1/churn/data/mor-datasqaud/data/recharge_202206.csv',
                          '/user/op_user1/churn/data/mor-datasqaud/data/recharge_20220915.csv',
                          '/user/op_user1/churn/data/nba-nbo-raw-data/refill/20220915_20221002.csv',
                          '/user/op_user1/churn/data/nba-nbo-raw-data/refill/20221003_20221022.csv',
                          '/user/op_user1/churn/data/nba-nbo-raw-data/refill/20221023_20221108.csv',
                          '/user/op_user1/churn/data/nba-nbo-raw-data/refill/20221109_20221121.csv'
                          ]
cols_int_refill_ini = ['msisdn', 'refill_amount']

#________ SC_COMPLEMENT
# input_path_sc_complement_ini = '/user/op_user1/churn/data/nba-nbo-raw-data/sc_complement/20221022.csv'
input_path_sc_complement_ini = '/user/op_user1/churn/data/nba-nbo-raw-data/sc_complement/20221121.csv'
cols_int_sc_complement_ini = ['code_plan']

#________ SC_CHANGE
input_paths_sc_change_ini = ['/user/op_user1/churn/data/mor-datasqaud/data/sc_charge_20220726.csv',
                             '/user/op_user1/churn/data/mor-datasqaud/data/sc_charge_20220725.csv',
                             '/user/op_user1/churn/data/mor-datasqaud/data/sc_change_20220915.csv',
                             '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20220915_20221002.csv',
                             '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20221003_20221022.csv',
                             '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20221023_20221108.csv',
                             '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20221109_20221121.csv'
                             ]
cols_int_sc_change_ini = ['ancien_plan', 'nouveau_plan']

#________ SC_MERGE
input_path_sc_complement = generate_preproc_path_ini("sc_complement", step="final")
input_path_sc_change = generate_preproc_path_ini("sc_change", step="final")


# FEATURE ENGINEERING ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def generate_feature_eng_path_ini(source_table_name, step):
    return f"/user/op_user1/churn/data/nba-nbo-use-cases-prod/campaign-1/feature_eng/{source_table_name}/{str(step)}"


# TODO update this dict regularly 
offer_dict_path = '/user/op_user1/churn/data/sc_dict/OMA_sc_dict_v1.csv'

initial_cols_to_drop_by_table = {
    'traffic_data': ['volume_data'],
    'traffic_sms': ['NBR_OUT', 'NBR_IN'],
    'traffic_voice_in': ['NBRE_ORANGE_MOBILE', 'NBRE_ORANGE_FIXE', 'NBRE_IAM_MOBILE', 'NBRE_IAM_FIXE',
                         'NBRE_INWI_MOBILE', 'NBRE_INWI_FIXE', 'NBRE_INTER', 'SECONDES_ORANGE_MOBILE',
                         'SECONDES_ORANGE_FIXE', 'SECONDES_IAM_MOBILE', 'SECONDES_IAM_FIXE',
                         'SECONDES_INWI_MOBILE', 'SECONDES_INWI_FIXE', 'SECONDES_INTER'],
    'traffic_voice_out': ['count_call_out_orange_mobile', 'count_call_out_orange_fixe',
                          'count_call_out_iam_mobile',
                          'count_call_out_iam_fixe', 'COUNT_CALL_OUT_INWI_MOBILE',
                          'COUNT_CALL_OUT_INWI_FIXE', 'COUNT_CALL_OUT_INTERNATIONAL',
                          'COUNT_CALL_OUT_AUTRE', 'DUR_CALL_OUT_ORANGE_MOBILE',
                          'DUR_CALL_OUT_ORANGE_FIXE', 'DUR_CALL_OUT_IAM_MOBILE',
                          'DUR_CALL_OUT_IAM_FIXE', 'DUR_CALL_OUT_INWI_MOBILE',
                          'DUR_CALL_OUT_INWI_FIXE', 'DUR_CALL_OUT_INTERNATIONAL',
                          'DUR_CALL_OUT_AUTRE'],
    'traffic_voice_in_out': ['COUNT_TRAFFIC_VOICE_OUT', 'COUNT_TRAFFIC_VOICE_OUT_3M',
                             'COUNT_TRAFFIC_VOICE_OUT_2M', 'COUNT_TRAFFIC_VOICE_OUT_1M',
                             'DUR_TRAFFIC_VOICE_OUT', 'DUR_TRAFFIC_VOICE_OUT_3M',
                             'DUR_TRAFFIC_VOICE_OUT_2M', 'DUR_TRAFFIC_VOICE_OUT_1M',
                             'COUNT_TRAFFIC_VOICE_IN', 'COUNT_TRAFFIC_VOICE_IN_3M',
                             'COUNT_TRAFFIC_VOICE_IN_2M', 'COUNT_TRAFFIC_VOICE_IN_1M',
                             'DUR_TRAFFIC_VOICE_IN', 'DUR_TRAFFIC_VOICE_IN_3M',
                             'DUR_TRAFFIC_VOICE_IN_2M', 'DUR_TRAFFIC_VOICE_IN_1M'],
    'refill': ['refill_amount'],
    'sc_merge': ['is_day_sc_change', 'code_plan', 'plan_tarifaire', 'cust_id', 'origin_code',
                 'origin_name', 'new_code', 'new_name', 'change_index', 'plan_code_before_change',
                 'plan_name_before_change', 'plan_code_after_change', 'plan_name_after_change',
                 'origin_plan_code', 'origin_voice_hours', 'origin_data_gb', 'origin_amount_ttc',
                 'new_plan_code', 'new_voice_hours', 'new_data_gb', 'new_amount_ttc'],
    'msisdn_base': ['start_streak', 'streak_ID', 'status_lag', 'BECOMES_SUSP_S01'],
    'training_set': ['streak_counter']
}


# MERGE FEATURES ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
def generate_merge_features_path_ini(step):
    return f"/user/op_user1/churn/data/nba-nbo-use-cases-prod/campaign-1/merge_features/{str(step)}"


# TRAINING & TARGET PARAMETERS ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
days_till_next_bill_date = 10
min_days_till_S03 = 79
max_days_till_S03 = 88
days_to_drop_beginning = 90  # features look into up to 3 months in the past
days_to_drop_end = days_till_next_bill_date + max_days_till_S03

# TRAINING SET ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
training_set_path = "/user/op_user1/churn/data/nba-nbo-use-cases-prod/campaign-1/training_set"

# SPLIT CG / TG ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
initial_path_CG_TG = "/user/op_user1/churn/data/nba-nbo-use-cases-prod/campaign-1/merge_features/final/year=2022/month=9/day=13"

# prop_TG = 0.8
prop_TG = 0.9

CG_TG_path = "/user/op_user1/churn/data/cg-tg_churn/cg-tg"

# PREDICTION ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
model_index = 1

max_pred_churn_dict = {
    1: 16000,
    18: 4000
}  # number of customers to be included in the lists to be send to Marketing, depending on billing date

path_df_prediction = "/user/op_user1/churn/data/nba-nbo-use-cases-prod/campaign-1/merge_features/final/year=2022/month=11/day=21"

path_cols_dtypes = f"/user/op_user1/churn/data/models_churn/M{model_index}/V2/cols_dtypes.csv"
path_feature_importance = f"/user/op_user1/churn/data/models_churn/M{model_index}/V2/feature_importance.csv"
path_model_weights = f"/user/op_user1/churn/data/models_churn/M{model_index}/V2/model_weights.dat"

path_campaign_list_all = "/user/op_user1/churn/data/nba-nbo-use-cases-prod/campaign-1/2022-12-18/list_pseudonymized_all.csv"
path_campaign_list_to_target = "/user/op_user1/churn/data/nba-nbo-use-cases-prod/campaign-1/2022-12-18/list_pseudonymized_to_target.csv"
