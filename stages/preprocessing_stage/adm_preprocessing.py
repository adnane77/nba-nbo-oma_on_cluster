from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.adm import Adm
from common.utils import *

class AdmPreprocessing(Preprocessing):
    """
    Preprocessing class for Administrative Data (ADM) entities.

    This class extends the Preprocessing class and provides specific preprocessing steps for Administrative Data (ADM)
    entities. It includes methods for joining the data with Technical Approval Codes (TAC) specifications and applying
    ranking replacements as defined in the entity's ranking_dict.

    Args:
        - entity (Adm, optional): An instance of the Adm entity class. Defaults to Adm().
        - df_tac (pandas.DataFrame, optional): A DataFrame containing Technical Approval Codes (TAC) specifications.
            Defaults to None.

    Attributes:
        - entity (Adm): An instance of the Adm entity class.
        - df_tac (pandas.DataFrame): A DataFrame containing Technical Approval Codes (TAC) specifications.

    Methods:
        - join_with_tac_specs(df): Joins the input DataFrame with Technical Approval Codes (TAC) specifications.
        - execute(df): Executes the preprocessing steps on the input DataFrame.

    Usage:
        adm_preprocessing = AdmPreprocessing(entity=Adm(), df_tac=tac_specifications_df)
        preprocessed_df = adm_preprocessing.execute(adm_data_df)
    """
    
    def __init__(self, entity=Adm(),df_tac = None):
        super().__init__(entity)
        self.df_tac = df_tac

    def join_with_tac_specs(self,df):
        """
        Joins the input DataFrame with Technical Approval Codes (TAC) specifications.

        This method fills forward and backward the TAC column, joins the DataFrame with the provided TAC specifications
        DataFrame, and replaces values in columns according to the entity's ranking_dict.

        Args:
            - df (pyspark.sql.DataFrame): The input DataFrame.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame after joining with TAC specifications and applying ranking replacements.
        """
        fill = [self.entity.tac, self.entity.tac+"_ff", self.entity.tac+"_fb"]
        df = Utils.fill_forward(df, id_column=self.entity.msisdn, key_column=self.entity.date, fill_column=self.entity.tac, new_col_name=fill[1])
        df = Utils.fill_backward(df, id_column=self.entity.msisdn, key_column=self.entity.date, fill_column=self.entity.tac, new_col_name=fill[2])
        df = df.withColumn(self.entity.tac, F.when(F.col(fill[1]).isNull(), F.col(fill[2])).otherwise(F.col(fill[1]))).drop(fill[1]).drop(fill[2])
        df = df.join(self.df_tac,on=self.entity.tac,how = "left")
        for col_name, v in self.entity.ranking_dict.items():
            df = df.replace(v, subset=[col_name])
        return df

    def execute(self, df=None):
        """
        Executes the preprocessing steps on the input DataFrame.

        This method applies the preprocessing steps for ADM entities, including getting the base data for all days,
        joining with TAC specifications, and returning the resulting DataFrame.

        Args:
            - df (pyspark.sql.DataFrame, optional): The input DataFrame. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The preprocessed DataFrame.
        """
        df = self.get_base_all_days(df)
        df = self.join_with_tac_specs(df)
        return df
