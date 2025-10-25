from common.utils import *
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.sc_complement import ScComplement
from entities.sc_change import ScChange
from datetime import timedelta


class ScComplementPreprocessing(Preprocessing):
    """
    Class for performing preprocessing on SC Complement entity data.

    This class inherits from the Preprocessing base class and provides specific preprocessing logic for SC Complement data.
    It includes a method to obtain the base DataFrame with all days for each MSISDN.

    Attributes:
        - entity: An instance of the ScComplement entity representing the SC Complement data.

    Methods:
        - __init__(self, entity=ScComplement()): Initialize the ScComplementPreprocessing object with an ScComplement entity instance.
        - get_base_all_days(self, df, min_date=MSISDN_base.begin_date, max_date=MSISDN_base.end_date): Generate the base DataFrame with all days for each MSISDN.
        - execute(self, df=None): Execute the SC Complement preprocessing, including creating a base DataFrame with all days for each MSISDN.
    """
    def __init__(self, entity=ScComplement()):
        super().__init__(entity)

    # TODO update stage to work with init as follow and in production with commented Create stage prod who inheritadte from this one 
    def get_base_all_days(self, df, min_date=MSISDN_base.begin_date, max_date=MSISDN_base.end_date):
        """
        Generate the base DataFrame with all days for each MSISDN.

        Args:
            - df: The input DataFrame containing the SC Complement data.
            - min_date: The minimum date for generating the base DataFrame. Defaults to the MSISDN_base.begin_date.
            - max_date: The maximum date for generating the base DataFrame. Defaults to the MSISDN_base.end_date.

        Returns:
            - df: The base DataFrame with all days for each MSISDN, including missing date entries.
        """
    # def get_base_all_days(self, df):
        msisdn_df = df.select(self.entity.msisdn).distinct()
        min_date = self.entity.start_date
        #max_date = self.entity.end_date
        
        max_date = Environment.extraction_end_date + timedelta(days=1)
        
        date_df = Utils.generate_series_dates_between(min_date, max_date, 60 * 60 * 24, "date")
        base_df = msisdn_df.crossJoin(date_df)
        df = df.withColumn(self.entity.msisdn_bis, F.col(self.entity.msisdn)).drop(F.col(self.entity.msisdn))
        conditions = [(base_df.msisdn == df.msisdn_bis)]
        df = base_df.join(df, on=conditions, how="left").drop(F.col(self.entity.msisdn_bis)).drop(F.col(self.entity.date_bis))
        return df

    def execute(self, df=None):
        """
        Execute the SC Complement preprocessing, including creating a base DataFrame with all days for each MSISDN.

        Args:
            - df: The input DataFrame containing the SC Complement data.

        Returns:
            - df: The preprocessed DataFrame with SC Complement data, including the base DataFrame with all days for each MSISDN.
        """
        df = self.get_base_all_days(df)
        return df
    
# class ScComplementPreprocessing(ScComplementPreprocessingInit):
#     def __init__(self):
#         super().__init__()

#     def execute(self, df=None):
#         min_date = ScChange().get_start_date()
#         max_date = self.entity.end_date
#         df = self.get_base_all_days(df,min_date=min_date,max_date=max_date)
#         return df
