#%%
from common.utils import Utils
from common.hardcoded import Environment
from data_preparation.needed_imports import *
import datetime
import pandas as pd
from data_preparation.churn_campaign import ChurnCampaign


#%% TODO to add as a stage and as last stage of churn_campaign ??? for future model version v2 and v3 since now v& is produced by old pipeline so this step can't be a stage from ChurnCampaign
class MergeList(ChurnCampaign):
    def __init__(self, list_model_version, today_date=Environment.today_date):
        super().__init__(today_date)
        self.next_billing_date = self.check_closest_bill_date()
        self.list_model_version = list_model_version
        self.columns_to_cast = [PredictionEntity.msisdn]
        self.columns_to_cast += ['v{}'.format(i) for i in list_model_version]
        self.stage = 'prediction'

    def load_list_by_version(self):
        list_df = []
        for model_index in self.list_model_version:
            df = PredictionEntity(model_index=model_index, billing_date=self.next_billing_date).load_csv()
            print(df.head(10))
            df['v{}'.format(model_index)] = 1
            df.rename(
                columns={PredictionEntity.churn_score: '{}_v{}'.format(PredictionEntity.churn_score, model_index)},
                inplace=True)
            list_df.append(df)

        return list_df

    def cast_to_integer(self, df):
        for col in self.columns_to_cast:
            df[col] = df[col].astype(int)

        return df

    def merge_list(self, list_df):
        df = pd.merge(*list_df, on=PredictionEntity.msisdn, how='outer')
        print(df.head())
        # df = df.drop('index',axis=1)
        # df = df.drop(PredictionEntity.group,axis=1)
        df = df.fillna(0)
        df = self.cast_to_integer(df)
        df = df.set_index(PredictionEntity.msisdn)

        return df

    def main(self):
        Utils.create_spark_session("MERGE_LIST_RUNNING")
        df_to_merge = self.load_list_by_version()
        df = self.merge_list(df_to_merge)
        print(df.head())
        print('Number of msisdn in both list : ', len(df[(df['v{}'.format(self.list_model_version[0])] == 1) & (
                    df['v{}'.format(self.list_model_version[1])] == 1)]))
        PredictionEntity(billing_date=self.next_billing_date, model_index=self.list_model_version[1]).save_csv(df,
                                                                                                               self.stage,
                                                                                                               merge_list=True)


# %%
if __name__ == '__main__':
    version_in_prod = Environment.version_in_prod
    CreateMergeList = MergeList(list_model_version=version_in_prod)
    CreateMergeList.main()
