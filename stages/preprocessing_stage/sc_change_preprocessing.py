from stages.preprocessing_stage.main_preprocessing import Preprocessing
from common.utils import *
from entities.sc_change import ScChange

class ScChangePreprocessing(Preprocessing):
    """
    Class for performing preprocessing on SC Change entity data.

    This class inherits from the Preprocessing base class and provides specific preprocessing logic for SC Change data.
    It includes a method to fill a column with a constant value, as well as obtaining the base DataFrame with all days for each MSISDN.

    Attributes:
        - entity: An instance of the ScChange entity representing the SC Change data.

    Methods:
        - __init__(self, entity=ScChange()): Initialize the ScChangePreprocessing object with an ScChange entity instance.
        - execute(self, df=None): Execute the SC Change preprocessing, including filling a column with a constant value and creating a base DataFrame.
    """
    def __init__(self, entity=ScChange()):
        """
        Initialize the ScChangePreprocessing object with an ScChange entity instance.

        Args:
            - entity: An instance of the ScChange entity for which preprocessing will be performed. Defaults to ScChange().
        """
        super().__init__(entity)

    def execute(self, df=None):
        """
        Execute the SC Change preprocessing, including filling a column with a constant value and creating a base DataFrame.

        Args:
            - df: The input DataFrame containing the SC Change data.

        Returns:
            df: The preprocessed DataFrame with SC Change data, including the specified column filled with a constant value and base data with all days for each MSISDN.
        """
        df = Utils.fill_column(df=df, column=self.entity.is_day_sc_change, value=1)
        df = self.get_base_all_days(df)
        return df