from pipelines.pipeline import Pipeline
from common.utils import Utils
import pyspark.sql.functions as F
import datetime


class RWPipeLine(Pipeline):
    """
    Class representing a data processing pipeline for incremental runs in a real-world use case.

    Attributes:
        - entity (Entity): An instance of the Entity class representing the data entity to be processed.
        - read (list): A list of boolean values indicating whether to load data from the previous stage.
        - init_pip (bool): A boolean value indicating whether to initialize the pipeline.
        - save (list): A list of boolean values indicating whether to save data after each stage.
        **args: Additional keyword arguments to pass to the base Pipeline class.

    Methods:
        - __init__(self, entity, read=[], init_pip=False, save=[], **args): Constructor method to initialize the RWPipeLine instance.
        - execute(self, df=None): Method to execute the pipeline on a DataFrame.

    Example:
        # Create an Entity instance representing the data entity to be processed
        entity = SomeEntity()
        # Create a RWPipeLine instance with stages
        stage1 = SomeDataProcessingStage()
        stage2 = AnotherDataProcessingStage()
        rw_pipeline = RWPipeLine(entity, stages=[stage1, stage2], read=[True, False], init_pip=True, save=[False, True])
        # Execute the pipeline on a DataFrame
        result_df = rw_pipeline.execute(input_df)
    """

    def __init__(self, entity, read=[], init_pip=False, save=[], **args):
        """
        Constructor method to initialize the RWPipeLine instance.

        Args:
            - entity (Entity): An instance of the Entity class representing the data entity to be processed.
            - read (list, optional): A list of boolean values indicating whether to load data from the previous stage. Defaults to an empty list.
            - init_pip (bool, optional): A boolean value indicating whether to initialize the pipeline. Defaults to False.
            - save (list, optional): A list of boolean values indicating whether to save data after each stage. Defaults to an empty list.
            - **args: Additional keyword arguments to pass to the base Pipeline class.
        """
        super().__init__(**args)
        self.entity = entity
        self.init_pip = init_pip

        if not read:
            self.read = [False for _ in range(len(self.stages))]
        else:
            self.read = read

        if not save:
            self.save = [True for _ in range(len(self.stages))]
        else:
            self.save = save

    # 2-  incremental run (training)
    #   -- laod base raw data
    #   -- load all merged faetures
    #   -- run label stage

    # 3- incremental prediction
    #   -- load new raw extraction
    #   -- preprocess and save
    #   -- load 100 days of preprocess
    #  ...
    def execute(self, df=None):
        """
        Method to execute the pipeline on a DataFrame.

        Args:
            - df (DataFrame, optional): The input DataFrame to be processed. Defaults to None.

        Returns:
            - DataFrame: The output DataFrame after executing all stages in the pipeline.
        """
        for stage, read, save in zip(self.stages, self.read, self.save):
            print(stage.stage_type)
            if read:
                if self.init_pip:
                    df = self.entity.load_previous_stage_init(stage.stage_type)
                else:
                    df = self.entity.load_previous_stage(stage.stage_type)

            df = stage.execute(df)
            # df.printSchema()
            if save and stage.stage_type != 'training':
                print(f'Saving {type(stage).__name__}!')

                if self.init_pip:
                    print('init_pipeline')
                    self.entity.save_init(df, stage=stage.stage_type)
                else:
                    # date_to_save = datetime.date(2023,8,2)
                    # if self.entity.date in df.columns:
                    #     df = df.dropduplicates(subset=[self.entity.msisdn,self.entity.date])  
                    print('Extraction dates : {} - {}'.format(self.entity.start_date, self.entity.end_date))
                    # TODO to use in case of missing date
                    # df = df.filter(F.col('date')==date_to_save)
                    self.entity.save_parquet(df, stage=stage.stage_type)

            print(f'Finished executing {type(stage).__name__}!')

        return df
