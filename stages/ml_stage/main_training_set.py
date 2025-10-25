from entities.offer import Offer
# from data_preparation.create_label_column import Label
import pyspark.sql.functions as F
from data_preparation.needed_imports import *
from common.hardcoded import Environment
class FilterSet:
    """
    FilterSet class is used to filter and prepare the training dataset.

    This class provides methods to filter and prepare the training dataset based on various criteria,
    such as filtering specific plan codes, excluding certain records, and keeping only active MSISDNs.

    Attributes:
        - type_regular (str): Constant representing the regular offer type.
        - type_yoxo (str): Constant representing the yoxo offer type.
        - plan_code (str): Column name representing the plan code in the DataFrame.
        - activ_status (list): List of active status values for filtering active MSISDNs.
        - to_exclude (str): Column name representing the 'to exclude' flag in the DataFrame.

    Args:
        - entity (Offer, optional): The entity object representing the Offer. Default is an instance of Offer.

    """

    # entity_list =[]
    type_regular = 'regular'
    type_yoxo = 'yoxo'
    plan_code = 'plan_code'
    activ_status = ['ACTIV','REHAB_S01','REHAB_S03']
    to_exclude = 'toexcludefromnbanboscope'
    
    def __init__(self, entity=Offer()):
        """
        Initialize the FilterSet with the provided entity.

        Args:
            - entity (Offer, optional): The entity object representing the Offer. Default is an instance of Offer.

        """
        self.stage_type = 'training'
        self.entity = entity
        # for entity in entities:
        #     self.entity_list.append(entity)
    
    # TODO to put in training stage
    def filter_plan(self,df,type_offer,pandas=None):
        """_summary_

        Args:
            - df (pyspark.sql.DataFrame): Input DataFrame to be filtered.

        Returns:
            - pyspark.sql.DataFrame: Filtered DataFrame based on plan codes and offer types.

        """
        # plan_dar_box = [620,723,724,725,736,549,548,727,791,758,783]
        # Environment.plan_to_exclude = [490,621] + plan_dar_box
        # Environment.plan_yoxo = [792,763,793,762,781,764,794]
        if not pandas:
            print('Debug main traning') 
            print(type_offer)
            print(self.type_yoxo)  
            print(self.plan_code)  
            print('yyyyyyyyyyyyyyyyyyyyyyyyyy')
            df.groupBy("plan_code").count().show(100)     
            df = df.filter(~F.col(self.plan_code).isin(Environment.plan_to_exclude))
            print('wwwwwwwwwwwwwwwwwwwwwwwwwww')
            df.groupBy("plan_code").count().show(100)
            if type_offer == self.type_regular:
                df = df.filter(~F.col(self.plan_code).isin(Environment.plan_yoxo))

            elif type_offer == self.type_yoxo:
                print('Filter_plan_yoxo')
                print('yoxo_paln:',Environment.plan_yoxo)
                print('xxxxxxxxxxxxxxxxxxxxxxxxxxxxx')
                print(df.groupBy("plan_code").count().show(100))
                df = df.filter(F.col(self.plan_code).isin(Environment.plan_yoxo))
            
        else:
            df = df[~df['plan_code'].isin(Environment.plan_to_exclude)]
            if type_offer == 'regular':
                df = df[~df['plan_code'].isin(Environment.plan_yoxo)]
            elif type_offer == 'yoxo':
                df = df[df['plan_code'].isin(Environment.plan_yoxo)]
        #     df = df[~df['plan_code'].isnull()]
            df['plan_code'] = df['plan_code'].astype(str)
        return df         


    def filter_scope(self,df,type_offer=None):
        """
        Filter the DataFrame by excluding records with 'to_exclude' flag.

        Args:
            - df (pyspark.sql.DataFrame): Input DataFrame to be filtered.
            - type_offer (string) : Offer Type
        Returns:
            - pyspark.sql.DataFrame: Filtered DataFrame with excluded records.

        """
        # TODO to update filter scope to work for regular + Yoxo (only work for regular now since sc_dict is used in merge feature and not sc_dict_yoxo)
        if not type_offer:
            df = df.filter(F.col(self.to_exclude)=='No')
        else:
            print('main_training_else')
            print('main_train_offer: ', type_offer)
            df = self.filter_plan(df,type_offer)
        return df
    
    def keep_only_active_msisdns(self,df):
        """
        Filter the DataFrame to keep only active MSISDNs.

        Args:
            - df (pyspark.sql.DataFrame): Input DataFrame to be filtered.

        Returns:
            - pyspark.sql.DataFrame: Filtered DataFrame containing only active MSISDNs.

        """

        # df = df.loc[df[MsisdnBase().status].isin(self.activ_status)]
        df = df.filter(F.col(MsisdnBase().status).isin(self.activ_status))
        
        
        return df

    
    def execute(self, df=None):
        """
        Execute the filtering process on the training dataset.

        This method filters the input DataFrame based on plan codes, offer types, and active MSISDNs.

        Args:
            - df (pyspark.sql.DataFrame, optional): Input DataFrame to be filtered. Default is None.

        Returns:
            - pyspark.sql.DataFrame: Filtered DataFrame after applying the specified filters.

        """
        
        df = self.filter_plan(df)
       
        return df
    

