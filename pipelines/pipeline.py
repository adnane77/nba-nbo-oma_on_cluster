class Pipeline:
    """
    Class representing a data processing pipeline.

    Attributes:
        - stages (list): A list of stages in the pipeline.

    Methods:
        - __init__(self, stages): Constructor method to initialize the Pipeline instance.
        - execute(self, df=None): Method to execute the pipeline on a DataFrame.

    Example:
        # Create a Pipeline instance with stages
        stage1 = SomeDataProcessingStage()
        stage2 = AnotherDataProcessingStage()
        pipeline = Pipeline([stage1, stage2])
        # Execute the pipeline on a DataFrame
        result_df = pipeline.execute(input_df)
    """

    def __init__(self, stages):
        """
        Constructor method to initialize the Pipeline instance.

        Args:
            - stages (list): A list of data processing stages to be executed in the pipeline.
        """
        self.stages = stages

    def execute(self, df=None):
        """
        Method to execute the pipeline on a DataFrame.

        Args:
            - df (DataFrame, optional): The input DataFrame to be processed. Defaults to None.

        Returns:
            - DataFrame: The output DataFrame after executing all stages in the pipeline.
        """
        for stage in self.stages:
            df = stage.execute(df)
        return df
