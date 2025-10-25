from abc import ABC, abstractmethod
from entities.feature_store import FeatureStore
from common.utils import *

class PostProcessingMain(ABC):
    """
    Abstract class representing a post-processing stage in a data processing pipeline.

    Attributes:
        - stage_type (str): A string representing the type of the post-processing stage.
        - entity (FeatureStore): An instance of the FeatureStore class used for the post-processing.

    Methods:
        - __init__(self, entity=FeatureStore()): Constructor method to initialize the PostProcessingMain instance.
        - change(self, col1, col2): Method to calculate the relative change between two columns in a DataFrame.
        - execute(self, df=None): Abstract method to execute the post-processing stage on a DataFrame.

    Example:
        # Create a subclass of PostProcessingMain
        class MyPostProcessingStage(PostProcessingMain):
            def execute(self, df=None):
                # Implement the post-processing logic here
                return processed_df
    """

    def __init__(self, entity=FeatureStore()):
        """
        Constructor method to initialize the PostProcessingMain instance.

        Args:
            - entity (FeatureStore, optional): An instance of the FeatureStore class used for the post-processing. Defaults to FeatureStore().
        """
        self.stage_type = 'postprocessing'
        self.entity = entity

    def change(self, col1, col2):
        """
        Method to calculate the relative change between two columns in a DataFrame.

        Args:
            - col1 (str): Name of the first column.
            - col2 (str): Name of the second column.

        Returns:
            - Column: A Column representing the relative change between the two columns.
        """
        return F.when(F.col(col1) + F.col(col2) == 0, 0).otherwise((F.col(col2) - F.col(col1)) / (F.col(col2) + F.col(col1)))

    @abstractmethod
    def execute(self, df=None):
        """
        Abstract method to execute the post-processing stage on a DataFrame.

        Args:
            - df (DataFrame, optional): The input DataFrame to be processed. Defaults to None.

        Returns:
            - DataFrame: The output DataFrame after executing the post-processing logic.
        """
        pass
