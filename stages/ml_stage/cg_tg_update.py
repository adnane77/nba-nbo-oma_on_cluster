from entities.offer import Offer
from entities.model import Model
from entities.cg_tg import CgTg as CgTgEntity
from common.hardcoded import LabelAttributes
from common.utils import Utils
# from entities.sc_merge import SC_merge
# from entities.prediction import Prediction as PredictionEntity
# from data_preparation.create_label_column import Label
import pyspark.sql.functions as F
# from stages.ml_stage.main_training_set import FilterSet
from data_preparation.needed_imports import *
import pandas as pd
import datetime
# TODO update MsisdnBase with Prediction
from common.hardcoded import Environment
import random as rd
from pyspark.sql.types import LongType
 
class CgTgUpdate():
    """
    Class for updating the Control Group (CG) and Target Group (TG) for a split.

    Args:
        - df_predict (DataFrame): The DataFrame with prediction data.
        - entity (CgTgEntity, optional): The entity for the Control Group and Target Group (default is CgTgEntity).

    Attributes:
        - entity (CgTgEntity): The entity for the Control Group and Target Group.
        - stage_type (str): The stage type, 'cg-tg'.
        - df_predict (DataFrame): The DataFrame with prediction data.

    Methods:
        - get_new_msisdn(df_split): Get new MSISDNs for the split.
        - get_info_previous_split(df_split): Get information about the previous split.
        - apply_info_previous_split(df_predict, control_group_past, target_group_past): Apply information from the previous split to the prediction DataFrame.
        - update_split_cg_tg(new_msisdn, control_group, target_group): Update the split for CG and TG based on new MSISDNs.
        - add_remaining_msisdn(new_msisdn_list, capped_X, new_split): Add remaining MSISDNs to the split.
        - execute(df_split=None): Execute the CG-TG update process on the input DataFrame.

    """
    
    def __init__(self,df_predict,entity=CgTgEntity()):
        # super().__init__(entity=entity)
        self.entity = entity
        self.stage_type = 'cg-tg'
        self.df_predict = df_predict.select([CgTgEntity.msisdn, CgTgEntity.date,CgTgEntity.status])

    def get_new_msisdn(self, df_split):
        """
        Get new MSISDNs for the split.

        Args:
            - df_split (DataFrame): The DataFrame with the split data.

        Returns:
            - list: A list of new MSISDNs.
        """
        set_split = set(df_split.dropDuplicates([self.entity.msisdn]).select(self.entity.msisdn).rdd.map(lambda x: x[0]).collect())
        set_new = set(self.df_predict.dropDuplicates([self.entity.msisdn]).select(self.entity.msisdn).rdd.map(lambda x: x[0]).collect())
        new_msisdn = list(set_new.difference(set_split))

        rd.shuffle(new_msisdn)
        
        return new_msisdn

    def get_info_previous_split(self,df_split):
        """
        Get information about the previous split.

        Args:
            - df_split (DataFrame): The DataFrame with the split data.

        Returns:
            - DataFrame: The DataFrame with the control group information from the previous split.
            - DataFrame: The DataFrame with the target group information from the previous split.
        """
        
        control_group_past = df_split.where(F.col(self.entity.group)==self.entity.control).select(F.col(self.entity.msisdn), F.col(self.entity.group)).withColumnRenamed(self.entity.msisdn, self.entity.msisdn_control)
        target_group_past = df_split.where(F.col(self.entity.group)==self.entity.target).select(F.col(self.entity.msisdn), F.col(self.entity.group)).withColumnRenamed(self.entity.msisdn, self.entity.msisdn_target)
        
        return control_group_past, target_group_past

    def apply_info_previous_split(self,df_predict, control_group_past, target_group_past):
        """
        Apply information from the previous split to the prediction DataFrame.

        Args:
            - df_predict (DataFrame): The DataFrame with the prediction data.
            - control_group_past (DataFrame): The DataFrame with the control group information from the previous split.
            - target_group_past (DataFrame): The DataFrame with the target group information from the previous split.

        Returns:
            - DataFrame: The DataFrame with the control group information applied from the previous split.
            - DataFrame: The DataFrame with the target group information applied from the previous split.
        """
        
        condition = [(control_group_past[self.entity.msisdn_control] == df_predict[self.entity.msisdn])]
        control_group = df_predict.join(control_group_past, on=condition, how='left').na.drop(subset=[self.entity.msisdn_control]).drop(self.entity.msisdn_control)
        
        condition = [(target_group_past[self.entity.msisdn_target] == df_predict[self.entity.msisdn])]
        target_group = df_predict.join(target_group_past, on=condition, how='left').na.drop(subset=[self.entity.msisdn_target]).drop(self.entity.msisdn_target)
        
        return control_group, target_group
    
    
    def update_split_cg_tg(self,new_msisdn,control_group,target_group):
        """
        Update the Control Group (CG) and Target Group (TG) split based on new MSISDNs.

        Args:
            - new_msisdn (list): A list of new MSISDNs.
            - control_group (DataFrame): The DataFrame with the control group information.
            - target_group (DataFrame): The DataFrame with the target group information.

        Returns:
            - list: The updated list of new MSISDNs.
            - int: The capped number of MSISDNs to add.
            - DataFrame: The DataFrame with the newly added MSISDNs.
        """
    # Compute proportion of TG on MSISDNs inherited from previous table
        nb_control = control_group.count()
        nb_target = target_group.count()
        prop = nb_target/(nb_target+nb_control)

        if prop < self.entity.prop_TG:
            # Number of MSISDNs to add to the TG to rebalance the split
            X = int(((self.entity.prop_TG-1)*nb_target + self.entity.prop_TG*nb_control)/(1 - self.entity.prop_TG))
            group_name = self.entity.target
        else:
            # Number of MSISDNs to add to CG to rebalance the split
            X = int(((1-self.entity.prop_TG)*(nb_control+nb_target)-nb_control)/self.entity.prop_TG)
            group_name = self.entity.control

        # TODO add if prop > self.entity.prop_TG

        # Capped X with length of remaining MSISDNs to assign
        capped_X = min(X,len(new_msisdn))

        if len(new_msisdn) > 0:
            print(new_msisdn)
            # Select capped_X MSISDNs and assign them to CG or TG depending on prop vs. self.entity.prop_TG
            msisdn_to_add = Utils.spark.createDataFrame(new_msisdn[:capped_X], LongType())
            msisdn_to_add = msisdn_to_add.withColumn(self.entity.group, F.lit(group_name))
            print("Saving new split, step 1 ...")
            # TODO instead of saving here add them control_target_group
            # msisdn_to_add.write.format("parquet").mode("append").option("path").save()
            # df_split = df_split.union(msisdn_to_add)
            
            
        else:
            
            print('No new msisdn to add : {}'.format(new_msisdn))
            msisdn_to_add = None
        return new_msisdn, capped_X, msisdn_to_add    
    def add_remaining_msisdn(self, new_msisdn_list, capped_X, new_split):
        """
        Add remaining MSISDNs to the split.

        Args:
            - new_msisdn_list (list): The list of remaining new MSISDNs.
            - capped_X (int): The capped number of MSISDNs to add.
            - new_split (DataFrame): The DataFrame with the split data.

        Returns:
            - DataFrame: The DataFrame with the updated split after adding remaining MSISDNs.
        """
                
        # Remove MSISDNs that were already added from the list and create two dataframes with the remaining
        # new MSISDNs : one to complete the TG and another to complete the CG
        del new_msisdn_list[:capped_X]
        print(new_split.count())
        # If there are still some new msisdn remaining, we reallocate them in the good proportions
        if len(new_msisdn_list)>0:
            
            threshold = int(self.entity.prop_TG*len(new_msisdn_list))
            
            msisdn_to_add_target = Utils.spark.createDataFrame(new_msisdn_list[:threshold], LongType())
            msisdn_to_add_target = msisdn_to_add_target.withColumn(self.entity.group, F.lit(self.entity.target))

            msisdn_to_add_control = Utils.spark.createDataFrame(new_msisdn_list[threshold:], LongType())
            msisdn_to_add_control = msisdn_to_add_control.withColumn("group", F.lit(self.entity.control))
            
            msisdn_to_add = msisdn_to_add_target.union(msisdn_to_add_control)
            print(msisdn_to_add.count())
            print("Adding new split, step 2 ...")
            new_split = new_split.union(msisdn_to_add)
            print(new_split.count())
        
        return new_split
   
    
    def execute(self,df_split=None):

        new_msisdn = self.get_new_msisdn(df_split)
        control_group_past, target_group_past = self.get_info_previous_split(df_split)
        control_group, target_group = self.apply_info_previous_split(self.df_predict, control_group_past, target_group_past)
        new_msisdn, capped_X, new_split = self.update_split_cg_tg(new_msisdn, control_group,target_group)
        if new_msisdn:
            new_split = self.add_remaining_msisdn(new_msisdn,capped_X,new_split)  
    
        return new_split