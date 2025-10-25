from common.utils import *
from common.hardcoded import MSISDN_base, SC_conf
from entities.msisdn_base import MsisdnBase
from abc import ABC, abstractmethod
from datetime import timedelta

class Preprocessing:
    """
    Abstract base class representing the preprocessing logic for different entity data.

    This class serves as a template for defining specific preprocessing steps for different entity data.
    It provides a common interface for preprocessing, as well as a utility method to create a base DataFrame
    with all days within a specified date range for each MSISDN.

    Attributes:
        - entity: The specific entity instance for which preprocessing will be performed.
        - stage_type (str): A string representing the type of preprocessing stage.

    Methods:
        - __init__(self, entity=None): Initialize the Preprocessing object with a specific entity instance.
        - get_base_all_days(self, df, min_date=MSISDN_base.begin_date, max_date=MSISDN_base.end_date): Create a base DataFrame
        - with all days within a specified date range for each MSISDN.
        - execute(self, df=None): Abstract method to be implemented by subclasses for performing entity-specific preprocessing.
    """
    
    def __init__(self,entity=None,min_date_init=None,max_date_init=None):
        self.entity = entity
        self.stage_type = 'preprocessing'
        self.min_date = min_date_init
        if max_date_init is not None:
            self.max_date = max_date_init
        else:
            self.max_date = Environment.extraction_end_date + timedelta(days=1)
        
        
        self.cols_to_fill = []
    
    def get_base_all_days(self, df):
        """
        Create a base DataFrame with all days within a specified date range for each MSISDN.

        Args:
            - df: The input DataFrame containing the entity data.

        Returns:
            - df: The DataFrame with the base data for all days within the specified date range for each MSISDN.
        """
        # TODO Put MSISDN_base.begin date in entity Base instead of harcode     
        # Use entity end_date instead of BASE_end_date harcoded 
        # self.min_date = self.entity.get_start_date()
        #if not self.min_date and not self.max_date:           
        #    self.min_date = self.entity.start_date
        #    self.max_date = self.entity.end_date

        # self.min_date = self.entity.get_start_date()
        if not self.min_date:
            self.min_date = self.entity.start_date
        # self.min_date = self.entity.start_date_pre
        if not self.max_date:
            self.max_date = self.entity.end_date + timedelta(days=1)
        ##
        print("Min Date : {}, Max Date {} ".format(self.min_date,self.max_date))

        #print("Affiche colonnes")
        #df.printSchema()
        print("List Columns")
        print(*df.columns)
        df.cache()
        df.select(df.columns).show()

        msisdn_df = df.select(self.entity.msisdn).distinct()
        #msisdn_df.cache()
        print("msisdn_df")
        msisdn_df.show()
        # if self.min_date is None:
        #     self.min_date = df.agg({self.entity.date: 'min'}).collect()[0]["min("+self.entity.date+")"]
        # if self.max_date is None:
        #     self.max_date = df.agg({self.entity.date: 'max'}).collect()[0]["max("+self.entity.date+")"] + datetime.timedelta(days=1)
        date_df = Utils.generate_series_dates_between(self.min_date, self.max_date, 60 * 60 * 24, "date")
        #print("date_df")
        #date_df.show()
        base_df = msisdn_df.crossJoin(date_df)
        #base_df.cache()
        #print("base_df")
        base_df.show()
        df = df.withColumn("msisdn_bis", F.col(self.entity.msisdn)).withColumn("date_bis", F.col(self.entity.date)).drop(F.col(self.entity.msisdn)).drop(F.col(self.entity.date))
        conditions = [(base_df.msisdn == df.msisdn_bis) & (base_df.date == df.date_bis)]
        #print("df updated")
        #df.show()
        df = base_df.join(df, on=conditions, how="left").drop(F.col("msisdn_bis")).drop(F.col("date_bis")).sort([self.entity.msisdn, self.entity.date], ascending=True)  #why sort .sort([self.entity.msisdn, self.entity.date], ascending=True)
        #print("end df")
        #df.show()
        return df

    def fill_nan_by_cols(self,df,cols_to_fill=None):
        if not cols_to_fill:
            cols_to_fill = self.cols_to_fill 
        for  col  in cols_to_fill: 
            df = Utils.fill_forward(df, self.entity.msisdn, self.entity.date, col, col)
            df = Utils.fill_backward(df, self.entity.msisdn, self.entity.date, col, col)
        
        return df         
    
    @abstractmethod
    def execute(self, df=None):
        """
        Abstract method to be implemented by subclasses for performing entity-specific preprocessing.

        Args:
            - df: The input DataFrame containing the entity data.

        Returns:
            - df: The preprocessed DataFrame specific to the entity.
        """
        pass

