from common.utils import *
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.refill import Refill

class RefillPreprocessing(Preprocessing):
    """
    Class for performing preprocessing on Refill entity data.

    This class inherits from the Preprocessing base class and provides specific preprocessing logic for Refill data.
    It includes a method to group the data by MSISDN and date, aggregating the refill amounts for each combination.

    Attributes:
        - entity: An instance of the Refill entity representing the Refill data.

    Methods:
        - __init__(self, entity=Refill()): Initialize the RefillPreprocessing object with a Refill entity instance.
        - __groupby_msisdn_date(self, df): Group the Refill data by MSISDN and date, aggregating the refill amounts.
        - execute(self, df=None): Execute the Refill preprocessing, including data grouping and creating a base DataFrame.
    """

    def __init__(self, entity=Refill()):
        super().__init__(entity)

    def __groupby_msisdn_date(self, df):
        """
        Group the Refill data by MSISDN and date, aggregating the refill amounts.

        Args:
            - df: The input DataFrame containing the Refill data.

        Returns:
            - df_grouped: The DataFrame with Refill data grouped by MSISDN and date, with refill amounts aggregated.
        """
        df = df.drop(*Refill.cols_to_drop_preproc)
        df_grouped = df.groupBy(self.entity.msisdn, self.entity.date).agg(F.sum(self.entity.refill_amount)).withColumnRenamed("sum("+self.entity.refill_amount+")", self.entity.refill_amount)
        return df_grouped
    def execute(self, df=None):
        """
        Execute the Refill preprocessing, including data grouping and creating a base DataFrame.

        Args:
            - df: The input DataFrame containing the Refill data.

        Returns:
            - df: The preprocessed DataFrame with Refill data, including base data with all days for each MSISDN.
        """
        df = self.__groupby_msisdn_date(df)
        df = self.get_base_all_days(df)
        return df