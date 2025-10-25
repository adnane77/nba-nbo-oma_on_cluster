#%%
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
import sys


class ChurnCampaign:
    """
    A class representing a churn campaign.

    Parameters:
       - today_date (datetime.date, optional): The date to use as the current date. Defaults to Environment.today_date.

    Attributes:
       - today_date (datetime.date): The current date used in the churn campaign.
    """

    def __init__(self, today_date=Environment.today_date):
        """
        Initialize a ChurnCampaign instance.

        Parameters:
           - today_date (datetime.date, optional): The date to use as the current date. Defaults to Environment.today_date.
        """
        self.today_date = today_date

    def check_closest_bill_date(self):
        """
        Check and return the closest bill date for the current month or next month.

        Returns:
           - datetime.date: The closest bill date.
        """
        bill_date_1 = 1
        bill_date_18 = 18

        # Get the current month and year
        current_month = self.today_date.month
        current_year = self.today_date.year
        nb_days_month = monthrange(current_year, current_month)[1]

        # Get the next bill dates in the current month and next month
        next_bill_date_1 = datetime.date(current_year, current_month, bill_date_1)
        next_bill_date_18 = datetime.date(current_year, current_month, bill_date_18)

        #Before adding one month, the forecast for the most recent campaign must be concluded.
        #---------------------------------------TO TEST IN NEXT MONTHS -----------------------------------------
        days_ahead = (4 - self.today_date.weekday()) % 7
        next_friday = self.today_date + datetime.timedelta(days=days_ahead)
        last_friday = next_friday - datetime.timedelta(days=7)

        if next_bill_date_18 >= last_friday and next_bill_date_18 < next_friday:
            next_bill_date_18 -= datetime.timedelta(days=nb_days_month)

        if next_bill_date_1 >= last_friday and next_bill_date_1 < next_friday:
            next_bill_date_1 -= datetime.timedelta(days=nb_days_month)

        #--------------------------------------------------------------------------------------------------------

        if next_bill_date_1 < self.today_date:
            next_bill_date_1 += datetime.timedelta(days=nb_days_month)  # Assuming a month has nb_days_month days
        if next_bill_date_18 < self.today_date:
            next_bill_date_18 += datetime.timedelta(days=nb_days_month)

        # Calculate the differences between the target date and the bill dates
        diff1 = next_bill_date_1 - self.today_date
        diff2 = next_bill_date_18 - self.today_date

        # Check which bill date is closest
        if diff1 < diff2:
            print(next_bill_date_1)
            return next_bill_date_1
        else:
            print(next_bill_date_18)
            return next_bill_date_18

    def get_prediction_date(self, next_bill_date):
        """
        Get the prediction date and the next campaign date.

        Parameters:
           - next_bill_date (datetime.date): The closest bill date.

        Returns:
           - datetime.date: The prediction date.
        
        Raises:
           - ValueError: If the next campaign date is before the next bill date.
        """
        # Find prediction date
        prediction_date = next_bill_date - datetime.timedelta(days=10)

        # Find next Friday (campaign date)
        days_ahead = (4 - self.today_date.weekday()) % 7
        next_friday = self.today_date + datetime.timedelta(days=days_ahead)
        print(next_friday)

        if next_friday < next_bill_date:
            #raise ValueError('No campaign to launch on {} for next bill date {}'.format(next_friday, next_bill_date))
            print('-----')

        return prediction_date

    def main(self, model_index, type_offer=None, update_cg=None):
        """_Create target list for campaign and list all with score associated to model index used for cg and tg on selected population (defined by type offer)

        Parameters:
           - model_index (_string_): _model version to use_
           - type_offer (_string_, optional): _To be specify only for yoxo offer_. Defaults to None.
           - update_cg (_booleen_, optional): _If cg/tg group has to be updated, if there is more than one pipeline used in production the update only has to be done once_. Defaults to None.
        """
        Utils.create_spark_session("CAMPAIGN_RUNNINH")
        next_billing_date = self.check_closest_bill_date()
        prediction_date = self.get_prediction_date(next_billing_date)
        print('===============')
        #prediction_date = datetime.datetime.strptime('2025-05-04', '%Y-%m-%d')
        print('Prediction date : ', prediction_date)
        print('load prediction date')
        df_predict = PredictionEntity().load_by_day(prediction_date, stage='merge_features')
        df_predict = FilterSet().keep_only_active_msisdns(df_predict)
        df_predict = df_predict.dropDuplicates(subset=[MsisdnBase.msisdn, MsisdnBase.date])
        print('PRINT df_predict')

        df_predict.show()
        if update_cg:
            print('update control/target group with new active msisdn')
            df_cg_tg = RWPipeLine(entity=CgTgEntity(), stages=[CgTgUpdate(df_predict)], read=[True]).execute()

        print('load cg tg')
        df_cg_tg = CgTgEntity().load_cg_tg()
        print('PRINT cg tg 2')
        df_cg_tg.show()

        print('start prediction for bill date : {} for {} using model version {}'.format(next_billing_date, type_offer,
                                                                                         model_index))
        RWPipeLine(
            entity=PredictionEntity(billing_date=next_billing_date, model_index=model_index, type_offer=type_offer),
            stages=[PredictChurn(df_cg_tg, next_billing_date, Model(model_index=model_index), type_offer=type_offer)]
            ).execute(df_predict)

        # print('update control/target group with new active msisdn')
        # df_cg_tg = RWPipeLine(entity=CgTgEntity(),stages=[CgTgUpdate(df_predict)],read=[True]).execute()
        # df_cg_tg = CgTgEntity().load_cg_tg()
        # print('start prediction for bill date : {} for regular using V2'.format(next_billing_date))
        # RWPipeLine(entity=PredictionEntity(billing_date=next_billing_date),
        #            stages=[PredictChurn(df_cg_tg,next_billing_date,Model(model_index=Environment.index_V2))]).execute(df_predict)
        # print('start prediction for bill date : {} for regular'.format(next_billing_date))
        # RWPipeLine(entity=PredictionEntity(billing_date=next_billing_date,model_index=Environment.index_all),
        #            stages=[PredictChurn(df_cg_tg,next_billing_date,Model(model_index=Environment.index_all))]).execute(df_predict)
        # print('start prediction for bill date : {} for yoxo'.format(next_billing_date))
        # RWPipeLine(entity=PredictionEntity(billing_date=next_billing_date,model_index=Environment.index_all,type_offer='yoxo'),
        #            stages=[PredictChurn(df_cg_tg,next_billing_date,Model(model_index=Environment.index_all),type_offer='yoxo')]
        #            ).execute(df_predict)        


#%%
if __name__ == '__main__':
    # today_date = datetime.date(2023, 6, 28)
    # CampaignProduction = ChurnCampaign(today_date=today_date)
    # TODO update pipeline to work with arg instead of using 3 pipeline as follow ongoing testing

    key_model_info = sys.argv[1]
    print(f"{key_model_info}")
    #key_model_info = "regular"
    type_offer = Environment.campaign_dict[key_model_info]['type_offer']
    model_index = Environment.campaign_dict[key_model_info]['model_version']
    update_cg = sys.argv[2]
    #update_cg = None

    print(type_offer)
    print(model_index)

    CampaignProduction = ChurnCampaign()
    CampaignProduction.main(model_index=model_index, type_offer=type_offer, update_cg=update_cg)
