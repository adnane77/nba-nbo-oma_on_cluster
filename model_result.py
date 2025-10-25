# %%
from common.utils import Utils
from common.hardcoded import Environment
from data_preparation.needed_imports import *
from stages.ml_stage.predict_churn import PredictChurn
from stages.ml_stage.cg_tg_update import CgTgUpdate
from pipelines.write_load_pipeline import RWPipeLine
import pyspark.sql.functions as F
from calendar import monthrange
from common.hardcoded import LabelAttributes
import datetime
from entities.model import Model
from stages.ml_stage.onehotencoder import OHE, OneHotEncoder
from stages.ml_stage.main_training_set import FilterSet
import numpy as np

import pandas as pd
from sklearn.metrics import precision_score, recall_score, accuracy_score

import sys
import subprocess

subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'tabulate==0.9.0'])
# subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'xgboost==1.6.2'])
from tabulate import tabulate
import xgboost


#%%
class ModelTrainingTestScore:
    offer_type_dict = {
        'yoxo': ''
    }
    cast_cols = ['MOST_USED_lac_M-3', 'MOST_USED_lac_M-2', 'MOST_USED_lac_M-1', 'MOST_USED_sac_M-3',
                 'MOST_USED_sac_M-2', 'MOST_USED_sac_M-1']

    def __init__(self, creation_date_training_set, testing_dates):
        """_This class is used to compared model result with version to be updated form harcoded_

        Args:
            creation_date_training_set (_date_): _date of creation of training set used for training and testing of the result_
            testing_dates (_list_): _list of date (datetime.date) to be used for results analysis, testing dates has to be outside of dates used for training
        """
        self.creation_date_training_set = creation_date_training_set
        self.testing_dates = testing_dates

    def cast_col_to_int(self, df):
        cols_to_cast = [col for col in self.cast_cols if col in df.columns]
        
        if not cols_to_cast:
            return df

        for col in cols_to_cast:
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0).astype(int)
        
        return df

    def load_label(self):
        # creation_date = datetime.date(2023,12,20)
        # creation_date = self.creation_date_training_set
        # creation_date = datetime.date(2023,12,5)
        label_df = Offer(type_offer='all', creation_date=self.creation_date_training_set).load_history()
        print("Liste dates")
        label_df.groupBy("date").count().show()

        #label_df.show()
        # TODO filter date by date here if ony one date is checked
        # dates_to_keep = [datetime.date(2023,8,22)]
        # dates_to_keep = self.testing_dates
        label_df = label_df.filter(F.col('date').isin(self.testing_dates))

        return label_df

    def load_agent_predict(self, df_cg_tg, model):
        # DO NOT CHANGE ANYTHING HERE, date is only to check if it'q a campaign week
        next_billing_date = datetime.date(2023, 8, 1)
        agent_predict = PredictChurn(df_cg_tg, next_billing_date, model)
        return agent_predict

    def print_recall(self, y_pred, y_true):
        results = []
        print("y_pred")
        print(len(y_pred))
        print("y_true")
        print(len(y_true))

        for K in (16000, 20000, 24000, 30000, 50000)  : #(1600, 2000, 2400, 3000, 4500)
            print('k_i:', K)
            sorted_pairs = sorted(zip(y_pred, y_true), key=lambda x: x[0], reverse=True)
            #print("Print pairs :")
            #print(sorted_pairs)
            y_k = [sorted_pairs[i][1] for i in range(K)]
            y_k_random = np.random.choice(y_true, size=K)
            recall = sum(y_k) / sum(y_true)
            recall_random = sum(y_k_random) / sum(y_true)
            lift_random = f'{int(np.round(recall / recall_random, 2))}X'
            results.append([K, recall, recall_random, lift_random])

        headers = ["K", "Recall", "Recall random", "Lift"]
        table = tabulate(results, headers=headers, tablefmt="fancy_grid")

        print(table)

    def predict_test(self, df, agent_predict, type_offer):
        #df.show()
        df = FilterSet().filter_plan(df, type_offer)
        print("filtering")
        df.show()
        df = agent_predict.apply_correct_type(df)
        print('Encoding features')
        #df[:10]
        df = agent_predict.encode_features(df)
        #df = self.cast_col_to_int(df)
        X, y = df.drop(LabelAttributes.label_susp_s03, axis=1), df[LabelAttributes.label_susp_s03]
        print("Generate prediction")
        df = X.reset_index(drop=True)
        # df_result = df[['msisdn']].copy()         
        df = agent_predict.keep_only_saved_columns(df)
        df = df[agent_predict.model_entity.model.feature_names]
        y_pred = list(agent_predict.model_entity.model.predict(xgboost.DMatrix(df)))
        y_true = list(y)

        return y_pred, y_true

    def print_precision(self, y_pred, y_true):
        results = []
        #print("y_pred") 
        #print(y_pred)
        #print("y_true")
        #print(y_true)
        for K in (16000, 20000, 24000, 30000, 50000):
            sorted_pairs = sorted(zip(y_pred, y_true), key=lambda x: x[0], reverse=True)
            print("Print len of sorted pairs :")
            print(len(sorted_pairs))
            y_k = [sorted_pairs[i][1] for i in range(K)]
            y_k_random = np.random.choice(y_true, size=K)
            precision = sum(y_k) / len(y_k)
            precision_random = sum(y_k_random) / len(y_k_random)
            lift_random = f'{int(np.round(precision / precision_random, 2))}X'
            results.append([K, precision, precision_random, lift_random])

        headers = ["K", "Precision", "Precision random", "Lift"]
        table = tabulate(results, headers=headers, tablefmt="fancy_grid")

        print(table)

    def print_score(self, df_all, agent_predict, type_offer):
        y_pred, y_true = self.predict_test(df_all, agent_predict, type_offer)
        print('y_pred : ', y_pred)
        print('y_true: ', y_true)
        print('Creating table')
        self.print_precision(y_pred, y_true)
        #self.print_recall(y_pred, y_true)
        

        threshold = 0.5
        # Convert continuous predictions to binary labels
        y_pred_binary = [1 if pred >= threshold else 0 for pred in y_pred]

        precision = precision_score(y_true, y_pred_binary)
        #recall = recall_score(y_true, y_pred_binary)
        accuracy = accuracy_score(y_true, y_pred_binary)

        print("Precision:", precision)
        #print("Recall:", recall)
        print("Accuracy:", accuracy)

    def main(self):
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        print('loading label')
        label_df = self.load_label()
        print('================================')
        label_df.show()
        print('================================')
        df_cg_tg = CgTgEntity().load_cg_tg()
        print('loading models')
        agent_predict_v2 = self.load_agent_predict(df_cg_tg, Model(model_index=Environment.index_V2))
        agent_predict_yoxo = self.load_agent_predict(df_cg_tg, Model(model_index=Environment.index_yoxo))
        agent_predict_all = self.load_agent_predict(df_cg_tg, Model(model_index=Environment.index_all))
        agent_predict_regular = self.load_agent_predict(df_cg_tg, Model(model_index=Environment.index_regular))

        # Printing for all score
        print('Creating score for Yoxo')
        print('Using yoxo model')
        self.print_score(label_df, agent_predict_yoxo, type_offer='yoxo')
        print('Using V2')
        self.print_score(label_df, agent_predict_v2, type_offer='yoxo')
        print('Using V2.2')
        self.print_score(label_df, agent_predict_all, type_offer='yoxo')
        print('Using regular')
        self.print_score(label_df, agent_predict_regular, type_offer='yoxo')

        print('Creating score for Regular')
        print('Using yoxo model')
        self.print_score(label_df, agent_predict_yoxo, type_offer='regular')
        print('Using V2')
        self.print_score(label_df, agent_predict_v2, type_offer='regular')
        print('Using V2.2')
        self.print_score(label_df, agent_predict_all, type_offer='regular')
        print('Using regular')
        self.print_score(label_df, agent_predict_regular, type_offer='regular')

        print('Creating score for All')
        print('Using V2')
        self.print_score(label_df, agent_predict_v2, type_offer='all')
        print('Using V2.2')
        self.print_score(label_df, agent_predict_all, type_offer='all')


#%%
if __name__ == '__main__':
    creation_date_training_set = datetime.date(2025, 5, 15)
    testing_dates = [datetime.date(2024, 10, 8), datetime.date(2024, 10, 22), datetime.date(2025, 1, 8), datetime.date(2025, 1, 22) ] #2023-08-22
    feature_store = ModelTrainingTestScore(creation_date_training_set=creation_date_training_set,
                                           testing_dates=testing_dates)
    feature_store.main()
    # print('Saving feature store')
