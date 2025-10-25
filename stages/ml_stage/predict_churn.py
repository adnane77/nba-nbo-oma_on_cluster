from entities.model import Model
from entities.prediction import Prediction as PredictionEntity
from common.hardcoded import LabelAttributes
import pyspark.sql.functions as F
from data_preparation.needed_imports import *
import pandas as pd
import datetime
from pyspark.sql.types import StringType
import pickle
#import gcsfs
import sys
import subprocess
#subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'xgboost==1.6.2'])
#subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'scikit-learn==1.0.2'])
# import pkg_resources
# pkg_resources.require("scikit-learn==1.0.2")
import sklearn
print(sklearn.__version__)
import xgboost
from stages.ml_stage.onehotencoder import OHE,OneHotEncoder

class PredictChurn:
    def __init__(self,df_cg_tg,billing_date,model_entity,type_offer=None):
        """_stage the predict target list and list all according with model is used and date for this campaign_

        Args:
           - df_cg_tg (_dataframe_): _pyspark dataframe that contains msisdn and their split between cg and tg_
           - billing_date (_date_): _next billing date will give prediction day to use to predict_
           - model_entity (_class_): _Model class to determine witch model versionto use for prediciton
           - type_offer (_type_, optional): _to specify only for yoxo population_. Defaults to None.
        """
        
        # TODO put df_cg_tg as optional argument so function from this class can be used outside without loading df_cg_tg
        self.stage_type = 'prediction'
        self.model_entity = model_entity
        print('====================================== Billing date check ================')
        print(billing_date)
        print(type_offer)
        self.entity = PredictionEntity(self.model_entity.model_index,billing_date,type_offer)
        self.df_cg_tg = df_cg_tg.toPandas()
        self.stage = 'prediction'


    def filter_billing_cycle(self,df):
        """
    Filter the DataFrame to include only rows with billing date matching the entity's billing_date.

    Args:
        - df (pandas.DataFrame): Input DataFrame.

    Returns:
        - pandas.DataFrame: DataFrame with rows filtered based on billing date.
    """
        df = df[df[self.entity.bill]==self.entity.billing_date.day]
        return df
    
    def add_date_by_columns(self,df):
        if "year" not in df.columns:
            df = df.withColumn("year", F.year(F.col(self.entity.date)))
        if "month" not in df.columns:
            df = df.withColumn("month", F.month(F.col(self.entity.date)))
        if "day" not in df.columns:            
            df = df.withColumn("day", F.dayofmonth(F.col(self.entity.date)))
        return df
    def apply_correct_type(self,df):
        """
    Apply the correct data types to specified columns in the DataFrame.

    Args:
        - df (pandas.DataFrame): Input DataFrame.

    Returns:
        - pandas.DataFrame: DataFrame with correct data types applied to the specified columns.
    """
        print("show data before conversion type")
        df.show()
        for col in self.entity.discrete_features:
            df = df.withColumn(col, F.col(col).cast(StringType()))
        df = df.toPandas()
        return df
    # TODO update with ecode used by ahmad
    def encode_features(self, df):
        """
    Encode discrete features in the DataFrame using one-hot encoding.

    Args:
        - df (pandas.DataFrame): Input DataFrame.

    Returns:
        - pandas.DataFrame: DataFrame with one-hot encoded discrete features.
    """
        df.loc[df['WIFI_CAPABLE']=='y', 'WIFI_CAPABLE'] = '1'
        encoded_features = self.model_entity.ohe.transform(df[self.entity.discrete_features].fillna('Unknown'))
        encoded_df = pd.DataFrame(encoded_features.toarray(), columns=self.model_entity.ohe.get_feature_names_out(self.entity.discrete_features))
        df.drop(columns=self.entity.discrete_features, inplace=True)
        df = pd.concat([df, encoded_df], axis=1)
        return df

    def keep_only_saved_columns(self,df):
        """
    Filter the DataFrame to include only columns that are present in the model's feature_names.

    Args:
        - df (pandas.DataFrame): Input DataFrame.

    Returns:
        - pandas.DataFrame: DataFrame with only the relevant columns for the model's prediction.
    """
        
        features_to_remove = []
        for col in list(df.columns):
            if col not in self.model_entity.model.feature_names:
                print(col)
                features_to_remove.append(col)
        df = df.drop(features_to_remove, axis=1)
        
        return df
    # @staticmethod
    # def filter_plan(df, type_offer=None):
    #     # TODO to automate from plan exclude from sc_dict
    #     plan_dar_box = [620,723,724,725,736,549,548,727,791,758,783]
    #     plan_to_exclude = [490,621] + plan_dar_box
    #     plan_yoxo = [792,763,793,762,781,764,794]

    #     df = df[~df['plan_code'].isin(plan_to_exclude)]
    #     if type_offer == 'regular':
    #         df = df[~df['plan_code'].isin(plan_yoxo)]
    #     elif type_offer == 'yoxo':
    #         df = df[df['plan_code'].isin(plan_yoxo)]
    # #     df = df[~df['plan_code'].isnull()]
    #     df['plan_code'] = df['plan_code'].astype(str)
    #     return df           
    # def filter_plan(self,df):
    #     """_summary_

    #     Args:
    #         df (_type_): _description_

    #     Returns:
    #         _type_: _description_
    #     """
    #     # TODO to automate from plan edfclude from sc_dict
    #     plan_dar_box = [620,723,724,725,736,549,548,727,791,758,783]
    #     plan_to_exclude = [490,621] + plan_dar_box
    #     plan_yoxo = [792,763,793,762,781,764,794]
        
    #     df = df.filter(~F.col(self.plan_code).isin(plan_to_exclude))
        
    #     # if self.entity.type_offer == self.type_regular:
    #     df = df.filter(~F.col(self.plan_code).isin(plan_yoxo))
    #     # elif self.entity.type_offer == self.type_yodfo:
    #     #     df = df.filter(F.col(self.plan_code).isin(plan_yoxo))
        
    #     return df
    
    # TO put in 
 
        
        
        
    def generate_prediction(self,df):
        """
    Generate churn predictions for the given DataFrame using the trained model.

    Args:
        - df (pandas.DataFrame): Input DataFrame.

    Returns:
        - pandas.DataFrame: DataFrame with churn predictions (churn score) for each MSISDN.
    """
        df = df.reset_index(drop=True)
        df_result = df[['msisdn']].copy()         
        df = self.keep_only_saved_columns(df)
        print("Number of columns : ")
        print(len(df.columns))


        print("Number of features columns :")
        print(len(self.model_entity.model.feature_names))
        missing_cols = set(self.model_entity.model.feature_names) - set(df.columns)

        print("Missing columns")
        print(missing_cols)
        df = df[self.model_entity.model.feature_names]      
        #df.info(verbose=True)
        #object_columns = ['MOST_USED_lac_M-3', 'MOST_USED_lac_M-2', 'MOST_USED_lac_M-1', 'MOST_USED_sac_M-3', 'MOST_USED_sac_M-2', 'MOST_USED_sac_M-1']
        # Convert object dtype to Integer
        object_columns = df.select_dtypes(include=['object']).columns.tolist()
        if object_columns :
            for c in object_columns:
                df[c] = pd.to_numeric(df[c], errors='coerce').fillna(0).astype(int)	
        
        pred = list(self.model_entity.model.predict(xgboost.DMatrix(df)))
        df_result[self.entity.churn_score] = pred

        return df_result
    
    
    def apply_cg_tg_split(self,df):
        """
    Apply customer group (cg) and target group (tg) split to the DataFrame.

    Args:
        - df (pandas.DataFrame): Input DataFrame.

    Returns:
        - pandas.DataFrame: DataFrame with customer group (cg) and target group (tg) split applied.
    """

        df = df.merge(
            self.df_cg_tg, on= MsisdnBase().msisdn, 
            how="left")
        self.entity.save_csv(df,self.stage,target_only=False)
        
        return df    
    
    def filter_target(self,df):
        """
    Filter the DataFrame to include only rows corresponding to the target group.

    Args:
        - df (pandas.DataFrame): Input DataFrame.

    Returns:
        - pandas.DataFrame: DataFrame with rows filtered based on the target group.
    """

        df = df[df[self.entity.group]==self.entity.target]
        df = df.drop_duplicates(subset=[self.entity.msisdn])
        df = df.set_index(self.entity.msisdn)
        df = df.drop(self.entity.group,axis=1)
        df = df.sort_values(by=self.entity.churn_score,ascending=False)
        df = df.head(self.entity.list_size)
        print('Min score : ',df[self.entity.churn_score].min())
        print('Max score : ',df[self.entity.churn_score].max())
        
        return df
    def execute(self,df=None ):
        """
        Execute the churn prediction process.

        This method takes a DataFrame as input, performs churn prediction using the model entity, and generates the
        churn prediction results.

        Args:
            - df (pyspark.sql.DataFrame): Input DataFrame for churn prediction.

        Returns:
            - pd.DataFrame: DataFrame containing the churn prediction results, including the churn score for each MSISDN.

        """
        print("dataframe of prediction")
        df.show()
        print('type_offer: ', self.entity.type_offer)
        df = FilterSet().filter_scope(df,self.entity.type_offer)
        df.groupBy("plan_code").count().show(100)
        print("Show filter data")
        df.show
        df = self.filter_billing_cycle(df)
        #print("show filetr_billing")
        #df.show()
        df = self.add_date_by_columns(df)
        df = self.apply_correct_type(df)
        print(df[:10])
        print('Encoding features')
        df = self.encode_features(df)
        print("Generate prediction")
        df = self.generate_prediction(df)
        df = self.apply_cg_tg_split(df)
        print('Filter target')
        df = self.filter_target(df)
        return df
