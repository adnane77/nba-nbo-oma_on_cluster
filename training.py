#%%
from common.utils import Utils
from common.hardcoded import Environment
from data_preparation.needed_imports import *
from stages.ml_stage.train_model import TrainingBestParams
from pipelines.write_load_pipeline import RWPipeLine
import pyspark.sql.functions as F
from calendar import monthrange
from common.hardcoded import LabelAttributes
import datetime
from entities.model import Model
from stages.ml_stage.onehotencoder import OHE, OneHotEncoder
from stages.ml_stage.main_training_set import FilterSet


#%%
class Training:
    """_This class used stage TrainingBestParameters to train a model on specifics dates and parameters defined on Environment class in harcoded _
    """

    def __init__(self, model_offer):
        """_summary_

        Args:
            model_offer (_string_): _defined wich offers are concerned, create version (index of a model) to save properly model parameters_. Options allow are ['yoxo','regular','all'].
        """
        range_dates = lambda start, end: [(y, m) for y in range(start[0], end[0] + 1) for m in
                                          range(start[1] if y == start[0] else 1, end[1] + 1 if y == end[0] else 13)]
        #self.training_paths = [Environment.prefix_training_set.format(year=year, month=month) for year, month in
        #                       range_dates(*Environment.training_date)]
        #self.testing_paths = [Environment.prefix_training_set.format(year=year, month=month) for year, month in
        #                      range_dates(
        #                          *Environment.testing_date)]  # TODO to add if there is more than one month of testing [:-1]
        training_date = [(2024, 10), (2024, 11), (2024, 12), (2025, 2), (2025, 3), (2025, 4)]
        self.training_paths = [Environment.prefix_training_set.format(year=year, month=month) for year, month in
                               training_date]
        testing_date = [(2025, 1)]
        self.testing_paths = [Environment.prefix_training_set.format(year=year, month=month) for year, month in
                               testing_date]
        # if model_offer:
        # TODO raise on error here and print option allow 
        self.model_offer = model_offer
        self.dict_model_info = Offer.offer_dict[self.model_offer]

    def main(self):
        Utils.create_spark_session("TRAINING_RUNNINH")
        RWPipeLine(entity=self.dict_model_info['model_entity'], stages=[TrainingBestParams(
            model_entity=self.dict_model_info['model_entity'],
            training_paths=self.training_paths,
            testing_paths=self.testing_paths,
            bucket_name=Environment.bucket_name_training_set,
            model_offer=self.model_offer,
            tuning_batch_border=Environment.tuning_batch_border,
            tuning_batch_len=Environment.tuning_batch_len,
            batch_size=Environment.batch_size,
            target_size=Environment.target_size,
            ohe=self.dict_model_info['ohe']
        )]).execute()


#%%
if __name__ == '__main__':
    TrainRegular = Training(model_offer='regular')
    TrainRegular.main()
    TrainAll = Training(model_offer='all')
    TrainAll.main()
    TrainYoxo = Training(model_offer='yoxo')
    TrainYoxo.main()
