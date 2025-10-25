from pipelines.pipeline import Pipeline
from common.utils import *
from pyspark import StorageLevel


class RWPipeLine(Pipeline):
    """
    Class representing a data processing pipeline for real-world use cases with read and save functionalities.

    Attributes:
        - read (list): A list of boolean values indicating whether to load data from the previous stage.
        - save (bool): A boolean value indicating whether to save data after each stage.
        - **args: Additional keyword arguments to pass to the base Pipeline class.

    Methods:
        - __init__(self, read=[], save=False, **args): Constructor method to initialize the RWPipeLine instance.
        - save_parquet(path, df): Static method to save DataFrame to parquet format with partitioning.
        - execute(self, df=None): Method to execute the pipeline on a DataFrame.

    Example:
        # Create a RWPipeLine instance with stages
        stage1 = SomeDataProcessingStage()
        stage2 = AnotherDataProcessingStage()
        rw_pipeline = RWPipeLine(stages=[stage1, stage2], read=[True, False], save=True)
        # Execute the pipeline on a DataFrame
        result_df = rw_pipeline.execute(input_df)
    """

    def __init__(self, read=[], save=False, **args):
        """
        Constructor method to initialize the RWPipeLine instance.

        Args:
            - read (list, optional): A list of boolean values indicating whether to load data from the previous stage. Defaults to an empty list.
            - save (bool, optional): A boolean value indicating whether to save data after each stage. Defaults to False.
            - **args: Additional keyword arguments to pass to the base Pipeline class.
        """
        super().__init__(**args)
        self.save = save

        if not read:
            self.read = [False for _ in range(len(self.stages))]
        else:
            self.read = read

    @staticmethod
    def save_parquet(path, df):
        """
        Static method to save DataFrame to parquet format with partitioning.

        Args:
            - path (str): The path where the DataFrame should be saved.
            - df (DataFrame): The DataFrame to be saved.

        Returns:
            - bool: True if the DataFrame was successfully saved, False otherwise.
        """
        print("save_parquet", df.columns)
        if "year" not in df.columns:
            df = df.withColumn("year", F.year("date"))
        if "month" not in df.columns:
            df = df.withColumn("month", F.month("date"))
        if "day" not in df.columns:
            df = df.withColumn("day", F.dayofmonth("date"))
        df.write.format("parquet").mode("overwrite").partitionBy("year", "month", "day").option("path", path).save()
        return True

    def execute(self, df=None):
        """
        Method to execute the pipeline on a DataFrame.

        Args:
            - df (DataFrame, optional): The input DataFrame to be processed. Defaults to None.

        Returns:
            - DataFrame: The output DataFrame after executing all stages in the pipeline.
        """
        for stage, read in zip(self.stages, self.read):
            print(f'Started executing {type(stage).__name__}...')
            # path = stage.entity.path_to_save + '_' + stage.stage_type + '.parquet'
            if stage == 'preprocesing':
                bucket_name = '/user/op_user1/churn/data/nba-nbo-preprocessing-refactor/'
            else:
                bucket_name = '/user/op_user1/churn/data/nba-nbo-features-engineering/'
            path = bucket_name + stage.entity.name
            if read:
                df = Utils.load_parquet(path)
            else:
                df = stage.execute(df)
                if self.save:
                    self.save_parquet(path, df)
            print(f'Finished executing {type(stage).__name__}!')
            if 'year' in df.columns:
                df = df.drop('year')
            if 'month' in df.columns:
                df = df.drop('month')
            if 'day' in df.columns:
                df = df.drop('day')
        return df.persist()
