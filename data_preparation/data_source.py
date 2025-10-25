import datetime
from pyspark.sql.types import *
import re

from dateutil.relativedelta import relativedelta
from dateutil.rrule import rrule, MONTHLY
from pyspark.sql import functions as F

#from fs.filesystem import FileSystem
from common.hardcoded import Environment
from common.utils import Utils
# from fs.hdfsstorage import HdfsStorage
from fs.hdfsclient import HDFSKerberos


class DataSource:
    """
    A class to handle loading and saving data from various stages in the pipeline.

    Attributes:
        - name (str): The name of the data source.
        - stage_load_dict (dict): A dictionary mapping stage names to input paths for loading data.
        - stage_save_dict (dict): A dictionary mapping stage names to output paths for saving data.
        - interval_features (int): The interval for features, used to get paths for loading parquet data.
        - end_date (datetime.date): The end date for data extraction.
        - interval_features (int): The interval for features, used to get paths for loading parquet data.
        - start_date (datetime.date): The start date for data extraction.

    Methods:
        - set_start_date(x): Set the start date for data extraction.
        - get_path(stage, entity_name=None): Get the path for loading data based on the stage and entity name.
        - get_range_path(input_path, start_date=None, end_date=None, duration=None): Get a list of paths for loading data within a date range.
        - load_raw_data(stage): Load raw data from the specified stage and return as a DataFrame.
        - load_parquet(stage): Load parquet data from the specified stage and return as a DataFrame.
        - save_partition_by_date(df, output_path, saving_type, date_column=None, saving_mode='append'): Save DataFrame partitioned by date in parquet format.
        - save_csv(df, stage, date_column=None, saving_mode='append'): Save DataFrame as CSV partitioned by date.
        - save_init(df, stage, date_column=None, saving_mode='overwrite'): Save initial DataFrame partitioned by date in parquet format.
        - save_parquet(df, stage, saving_mode='append', min_date=None): Save DataFrame as parquet partitioned by date with optional filtering.
        - load_previous_stage(stage): Load the output of the previous stage.
        - load_previous_stage_init(stage): Load the output of the previous stage with historical data.
        - load_history(stage=None, entity_path=None, year=None): Load historical data from a specific stage for a given year or entity path.
        - load_by_day(date_load, stage=None, entity_name=None, entity_path=None): Load data for a specific day.
        - load_by_month(date_load, stage=None, entity_path=None): Load data for a specific month.
    """

    name = 'data_source'

    stage_load_dict = {
        'preprocessing': Environment.raw_data_path,
        'feature_extraction': Environment.preprocessing_path,
        'feature_engineering': Environment.feat_eng_path,
        'merge_features': Environment.merge_features_path,
        'training': Environment.training_path,
        'cg-tg': Environment.cg_tg_path,
        'prediction': Environment.merge_features_path
    }

    stage_save_dict = {
        'preprocessing': Environment.preprocessing_path,
        'feature_extraction': Environment.feat_eng_path,
        'postprocessing': Environment.merge_features_path,
        'training': Environment.training_path,
        'cg-tg': Environment.cg_tg_path,
        'prediction': Environment.churn_campaign
    }

    interval_features = 100

    def __init__(self):
        """
        Initializes the DataSource class.
        """

        self.end_date = Environment.extraction_end_date
        self.interval_features = 100
        # self.start_date = self.end_date - datetime.timedelta(days=8)
        # in __init__ function
        self.start_date =self.end_date - datetime.timedelta(days=Environment.historical_depth)
        # TODO create entity.interval_features ???

    def set_start_date(self, x):
        """
        Set the start date for data extraction.

        Args:
            x (datetime.date): The start date.
        """
        self.start_date = x

    @staticmethod
    def get_path(stage, entity_name=None):
        """
        Get the path for loading data based on the stage and entity name.

        Args:
            - stage (str): The stage name.
            - entity_name (str, optional): The entity name. Defaults to None.

        Returns:
            - str: The path for loading data.
        """

        folder_path = DataSource.stage_load_dict[stage]

        if entity_name:
            entity_path = '{}/{}'.format(folder_path, entity_name)
        else:
            entity_path = folder_path

        return entity_path

    @staticmethod
    def get_range_path(input_path, start_date=None, end_date=None, duration=None):
        """
        Get a list of paths for loading data within a date range.

        Args:
            - input_path (str): The input path.
            - start_date (datetime.date, optional): The start date of the date range. Defaults to None.
            - end_date (datetime.date, optional): The end date of the date range. Defaults to None.
            - duration (int, optional): The duration of the date range in days. Defaults to None.

        Returns:
            list: A list of paths within the specified date range.
        """
        # TODO add var for format of year month day ???
        # create tab with datetime object per month inside interval
        if not start_date:
            start_date = end_date - datetime.timedelta(days=duration)
        if not end_date:
            end_date = start_date + datetime.timedelta(days=duration)

        dates = [
            dt
            for dt in rrule(
                MONTHLY,
                dtstart=start_date,
                until=end_date + relativedelta(months=+1),
                bymonthday=-1,
            )
        ]
        # create dicts by years as keys then dict with month inside interval as keys
        year_months = {
            k: {i: [] for i in [x.month for x in dates if x.year == k]}
            for k in [x.year for x in dates]
        }

        # fill dictionary with related days
        while start_date <= end_date:
            year_months[start_date.year][start_date.month].append(start_date.day)
            start_date += datetime.timedelta(days=1)

        interval_paths = []
        for year, months_days in year_months.items():
            for month, days in months_days.items():
                days_len = len(days)
                # days = "{" + str(days).strip("[]").replace(" ", "") + "}"
                # path_ = 'year={}/month={}/day={}'.format(year, month, days)
                # if days_len > 0:
                #     interval_paths.append(path_)
                if days_len > 0:
                    for day in days:
                        path_ = 'year={}/month={}/day={}'.format(year, month, day)
                        interval_paths.append(path_)

        interval_paths = ['{}/{}'.format(input_path, path_) for path_ in interval_paths]
        
        #print("List des path créés :")
        #for p in interval_paths:
        #    print(p)


        hdfs_client = HDFSKerberos()
        correct_paths = []
        for int_path in interval_paths:
            if hdfs_client.exists(int_path):
                print("path exists")
                correct_paths.append(int_path)

        print("List des paths correct :")
        for p in correct_paths:
            print(p)

        return correct_paths

    def load_raw_data(self, stage):
        """
        Load raw data from the specified stage and return as a DataFrame.

        Args:
            - stage (str): The stage name.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the raw data.
        """
        paths = self.get_path(stage, self.name)
        df = Utils.spark.read.csv(*paths)

        return df

    def load_parquet(self, stage):
        """
        Load parquet data from the specified stage and return as a DataFrame.

        Args:
            - stage (str): The stage name.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the parquet data.
        """
        paths = self.get_path(stage, self.name)
        df = Utils.spark.read.parquet(*paths)

        return df

    def load_sql(self):
        pass

    def save_partition_by_date(self, df, output_path, saving_type, date_column=None, saving_mode='append'):
        """
        Save DataFrame partitioned by date in parquet format.

        Args:
            - df (pyspark.sql.DataFrame): The DataFrame to save.
            - output_path (str): The GCP path for saving the data.
            - date_column (str, optional): The date column inside the DataFrame. Defaults to None.
            - saving_type (str): The format to be saved (e.g., 'csv' or 'parquet').
            - saving_mode (str, optional): The saving mode. Defaults to 'append'.
        """
        accepted_mode = ['append', 'overwrite']

        if saving_mode not in accepted_mode:
            raise ValueError('Saving is not accepted, authorize saving mode {}'.format(accepted_mode))

        if saving_mode == 'overwrite':
            print('Mode overwrite used')
           #  Utils.spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

        # TODO add check if end_date (or start_date) in date saved in output_path/year.max_date/

        if date_column:
            # create dates columns to parition the storage based on them
            if "year" not in df.columns:
                df = df.withColumn("year", F.year(F.col(date_column)))
                #df.select("year").show()
            if "month" not in df.columns:
                df = df.withColumn("month", F.month(F.col(date_column)))
                #df.select("month").show()
            if "day" not in df.columns:
                df = df.withColumn("day", F.dayofmonth(F.col(date_column)))
                #df.select("day").show()
            #print("showing data  ...")
            print("List columns : {}".format(df.columns))
            
            #df.printSchema()
            #if df.rdd.isEmpty() :
            #    print("DataFrame is empty")
            #else:
            #    df.count()
           

            #df.show()
            #df.write.format(saving_type).mode(saving_mode).partitionBy("year", "month", "day").option("path", output_path).save()
            #df.coalesce(200).write.format(saving_type).mode(saving_mode).partitionBy("year", "month", "day").option("compression", "snappy").save(output_path)
            df.coalesce(100).write.format(saving_type).mode(saving_mode).partitionBy("year", "month", "day").option("compression", "snappy").save(output_path)
           # except:
           # print("Data does not written into partition")
           #     pass
        else:
            try:
                df.write.mode(saving_mode).format(saving_type).save(output_path)
            except:
                print("data does not written into partition")
                pass

    def save_csv(self, df, stage, date_column=None, saving_mode='append'):
        """
        Save DataFrame as CSV partitioned by date.

        Args:
            - df (pyspark.sql.DataFrame): The DataFrame to save.
            - stage (str): The stage name.
            - date_column (str, optional): The date column inside the DataFrame. Defaults to None.
            - saving_mode (str, optional): The saving mode. Defaults to 'append'.
        """
        output_path = '{}/{}'.format(self.stage_save_dict[stage], self.name)
        print('###+ :', output_path)

        self.save_partition_by_date(df, output_path, 'csv', date_column, saving_mode)

    def save_init(self, df, stage, date_column=None, saving_mode='overwrite'):
        """
        Save initial DataFrame partitioned by date in parquet format.

        Args:
            - df (pyspark.sql.DataFrame): The DataFrame to save.
            - stage (str): The stage name.
            - date_column (str, optional): The date column inside the DataFrame. Defaults to None.
            - saving_mode (str, optional): The saving mode. Defaults to 'overwrite'.
        """
        output_path = '{}/{}'.format(self.stage_save_dict[stage], self.name)
        print(output_path)
        self.save_partition_by_date(df, output_path, 'parquet', date_column, saving_mode)

    def save_parquet(self, df, stage, saving_mode='append', min_date=None):
        """
        Save DataFrame as parquet partitioned by date with optional filtering.

        Args:
           - df (pyspark.sql.DataFrame): The DataFrame to save.
           - stage (str): The stage name.
           - saving_mode (str, optional): The saving mode. Defaults to 'append'.
           - min_date (datetime.date, optional): The minimum date for filtering the data. Defaults to None.
        """
        print("Min date : ", min_date)

        if min_date:
            print('Filtering by start date')
            df = df.filter(F.col(self.date) > min_date)
            print('Saving only new data')

        self.save_init(df=df, stage=stage, date_column=self.date, saving_mode=saving_mode)
        # self.save_init(df,stage,self.date,saving_mode)
        print('Table {} saved at stage : {}'.format(self.name, stage))

    def save_sql(self):
        pass


class DataSourceOma(DataSource):
    """
    A custom DataSource class specific to the OMA project.

    Attributes:
        - co_id (str): The column name representing the company ID.
        - drop_columns (list or None): The list of column names to drop from the data (if applicable).
    """

    co_id = 'co_id'
    drop_columns = None

    def __init__(self):
        """Initialize the DataSourceOma instance."""
        super().__init__()

    def get_last_table_extract(self):
        """
        Get the name of the last uploaded file for the associated raw data folder using the naming convention.

        Raises:
            - ValueError: Raised when there is more than one file matching the extraction date.

        Returns:
            - str: The name of the last extracted file.
        """
        input_path = '{}/{}'.format(Environment.raw_data_path, self.name)
        # get list of file in this folder who match extraction_date
        extraction_date = self.get_convention_date()
        hdfs_client = HDFSKerberos()
        #fs = storage.getClient()

        list_match = [i.split('/')[-1].split('.')[0] for i in hdfs_client.list(input_path) if
                      bool(re.search(extraction_date, i.split('/')[-1].split('.')[0].split('_')[-1])) is True]

        # TODO add condition to split with tab to get date end extraction date
        if len(list_match) > 1:
            raise ValueError(
                'Too many files matching extraction date - Resolve issue for table {} with following files : {}'.format(
                    self.name, list_match))
        if not list_match:
            raise ValueError('No files matching with date {} for table {}'.format(self.end_date, self.name))

        return list_match[0]

    def get_extraction_dates(self):
        """
        Retrieve all extraction dates of the concerned entity from the raw_data bucket.

        Returns:
            - list: A list of extraction dates as datetime objects.
        """
        # storage_client = storage.Client()
        # bucket =storage_client.get_bucket(Environment.raw_data_path.split('/')[2])
        # blobs = bucket.list_blobs(prefix=self.name)

        hdfs_client = HDFSKerberos()
        files = hdfs_client.list("{}/{}".format(Environment.raw_data_path, self.name))
        prefix = self.name
        print(files)
        print("self.name",self.name)

        blobs = [fic for fic in files if fic.startswith(prefix)]



        date_format = '%Y%m%d'
        list_end_date = []
        for blob in blobs:
            date_string = blob.split('/')[-1].split('.')[0].split('_')[-1]
            # condition
            if date_string == "":
                continue
            
            print("Date string : ", date_string)
            list_end_date.append(datetime.datetime.strptime(date_string, date_format).date())
        
        print("List_end_date :")
        print(*list_end_date) 
        return list_end_date

    def get_convention_date(self):
        """
        Define the extraction date of a new uploaded file based on the end_date using the naming convention.

        Returns:
            - str: The extraction date of the new uploaded file as a string.
        """
        # TODO create interval_extraction date instead of one date ????
        # TODO define extraction data as today - 1
        extract_day = self.end_date.day
        extract_month = self.end_date.month
        extract_year = self.end_date.year

        # add 0 if days are inferior than 10 same for months
        if extract_day < 10: extract_day = '0{}'.format(extract_day)
        if extract_month < 10: extract_month = '0{}'.format(extract_month)
        extraction_date = '{}{}{}'.format(extract_year, extract_month, extract_day)

        return extraction_date

    def get_table_schema(self, struct_type):
        """
        Retrieve the schema of the table as a StructType list of columns.

        Args:
            struct_type (dict): A dictionary representing the struct type information for the table.

        Returns:
            pyspark.sql.types.StructType: The schema of the table.
        """

        # Added to resolve co_id column not inside of any data source before this date
        if self.end_date < datetime.date(2023, 5, 3):
            struct_type = {key: value for key, value in struct_type.items() if key != self.co_id}

        table_schema = StructType(
            [StructField(keys, values) for keys, values in struct_type.items()]
        )
        return table_schema

    # TODO add drop option ??
    # previous date as bool and use self.previous date ??
    def correct_date_format(self, df, previous_date=None):
        """
        Update the format of date columns as datetime Spark columns.

        Args:
            - df (pyspark.sql.DataFrame): The DataFrame to update.
            - previous_date (str, optional): The previous name of the date column. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame with corrected date formats.
        """

        if previous_date:
            drop_column = True
        else:
            previous_date = self.date
            drop_column = False

        df = df.withColumn(self.date, F.to_date(F.col(previous_date), 'dd-MM-yyyy'))

        if drop_column:
            df = df.drop(F.col(previous_date))

        return df

    def load_raw_data(self, encoding_type='latin1', co_id=None):
        """
        Load raw data from the data source.

        Args:
            - encoding_type (str, optional): The encoding type. Defaults to 'latin1'.
            - co_id (str, optional): The co_id column. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the raw data of the last extraction.
        """
        # TODO add encoding as a variable self.encoding
        stage = 'preprocessing'
        input_path = self.get_path(stage, self.name)
        table_schema = self.get_table_schema(self.struct_type)
        last_file = self.get_last_table_extract()
        input_path = ['{}/{}.csv'.format(input_path, last_file)]

        df = Utils.spark.read.option('header', True).option('delimiter', self.delimiter).option('encoding',
                                                                                                encoding_type).schema(
            table_schema).csv(*input_path)

        # TODO update schema of table after reading it and after droping co_id == drop co_id of schema of table
        if not co_id and self.co_id in df.columns:
            df = df.drop(self.co_id)

        return df

    def load_history_raw_data(self, list_extraction_dates=None):
        """
        Load historical raw data for the entity.

        Args:
            - list_extraction_dates (list, optional): A list of extraction dates. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the historical raw data.
        """
        # retrieve all extraction date of entity concerned
        if not list_extraction_dates:
            list_extraction_dates = self.get_extraction_dates()

        # load df by extraction dates
        df_list = []
        for extraction_date in list_extraction_dates:
            print(extraction_date)
            self.end_date = extraction_date
            # Add condition 
            try :
                df = self.load_raw_data()
                df_list.append(df)
            except Exception as e:
                print(e)
                print(f"cannot load {extraction_date}")

            

        # merge all df together
        df_history = df_list[0]
        for df in df_list[1:]:
            df_history = df_history.union(df)

        # update dates
        self.start_date = list_extraction_dates[0]
        self.end_date = list_extraction_dates[-1]
        return df_history

    def load_parquet(self, stage=None, interval=None):
        """
        Load parquet data for the specified stage and interval.

        Args:
            - stage (str, optional): The stage name. Defaults to None.
            - interval (str, optional): The interval duration. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the parquet data.
        """
        if not stage:
            stage = 'feature_extraction'
        if not interval:
            interval = self.interval_features

        entity_path = self.get_path(stage, self.name)

        print(entity_path)

        print("End Date of extraction : ", self.end_date)
        print("Environmen.extraction end date :", Environment.extraction_end_date) 
        # previous_end_date = self.get_start_date()
        # interval_paths = self.get_range_path(entity_path,end_date=previous_end_date,duration=self.interval_features)
        interval_paths = self.get_range_path(entity_path, end_date=self.end_date, duration=interval)
        print("Interval of Dates : ")
        print(*interval_paths)
        df = Utils.spark.read.parquet(*interval_paths)

        return df

    def load_by_duration(self, stage, duration, end_date=Environment.extraction_end_date):
        """
        Load data for a specific duration.

        Args:
            - stage (str): The stage name.
            - duration (str): The duration for which to load data.
            - end_date (datetime.date, optional): The end date for the duration. Defaults to Environment.extraction_end_date.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the data for the specified duration.
        """
        entity_path = self.get_path(stage, self.name)
        print("Entity_path = {} end_date = {}, duration = {}".format(entity_path, end_date, duration))
        interval_paths = self.get_range_path(entity_path, end_date=end_date, duration=duration)
        print("Interval_paths = {}".format(interval_paths))
        df = Utils.spark.read.parquet(*interval_paths)
        return df

        # TODO to replace by load_by_stage

    def load_previous_stage(self, stage):
        """
        Load the output of the previous stage.

        Args:
            - stage (str): The current stage name.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the data from the previous stage.
        """
        print(stage)
        if stage == 'preprocessing':
            return self.load_raw_data()
        elif stage == 'feature_extraction':
            return self.load_parquet()

    def load_previous_stage_init(self, stage):
        """
        Load the output of the previous stage with historical data.

        Args:
            - stage (str): The current stage name.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the data from the previous stage with historical data.
        """
        print(stage)
        if stage == 'preprocessing':
            return self.load_history_raw_data()
        elif stage == 'feature_extraction':
            return self.load_history(stage=stage)

    def load_history(self, stage=None, entity_path=None, year=None):
        """
        Load historical data from a specific stage for a given year or entity path.

        Args:
            - stage (str, optional): The stage name. Defaults to None.
            - entity_path (str, optional): The entity path. Defaults to None.
            - year (int, optional): The year for which to load data. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the historical data.
        """
        # TODO put production entity path
        if not entity_path:
            entity_path = self.get_path(stage, self.name)
        if year:
            entity_path += '/year={}'.format(year)
        df = Utils.spark.read.parquet(entity_path)

        return df

    def load_by_day(self, date_load, stage=None, entity_name=None, entity_path=None):
        """
        Load data for a specific day.

        Args:
            - date_load (datetime.date): The date for which to load data.
            - stage (str, optional): The stage name. Defaults to None.
            - entity_name (str, optional): The entity name. Defaults to None.
            - entity_path (str, optional): The entity path. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the data for the specified day.
        """
        if not entity_path:
            entity_path = self.get_path(stage, entity_name)
        entity_path = '{}/year={}/month={}/day={}'.format(entity_path, date_load.year, date_load.month, date_load.day)

        df = Utils.spark.read.parquet(entity_path)

        return df

    def load_by_month(self, date_load, stage=None, entity_path=None):
        """
        Load data for a specific month.

        Args:
            - date_load (datetime.date): The date for which to load data.
            - stage (str, optional): The stage name. Defaults to None.
            - entity_path (str, optional): The entity path. Defaults to None.

        Returns:
            - pyspark.sql.DataFrame: The DataFrame containing the data for the specified month.
        """

        if not entity_path:
            entity_path = '{}/{}'.format(self.stage_load_dict[stage], self.name)

        entity_path = '{}/year={}/month={}'.format(entity_path, date_load.year, date_load.month)

        df = Utils.spark.read.parquet(entity_path)

        return df

    def save_init(self, df, stage, date_column=None, saving_mode='overwrite'):
        """
        Save initial DataFrame partitioned by date in parquet format.

        Args:
            - df (pyspark.sql.DataFrame): The DataFrame to save.
            - stage (str): The stage name.
            - date_column (str, optional): The date column inside the DataFrame. Defaults to None.
            - saving_mode (str, optional): The saving mode. Defaults to 'overwrite'.
        """
        output_path = '{}/{}'.format(self.stage_save_dict[stage], self.name)
        if not date_column:
            date_column = self.date
        print("Path : ",output_path)
        print("Date partition : ",date_column)
        self.save_partition_by_date(df, output_path, 'parquet', date_column, saving_mode)

    def save_parquet(self, df, stage, saving_mode='append', min_date=None):
        """
        Save DataFrame as parquet partitioned by date with optional filtering.

        Args:
            - df (pyspark.sql.DataFrame): The DataFrame to save.
            - stage (str): The stage name.
            - saving_mode (str, optional): The saving mode. Defaults to 'append'.
            - min_date (datetime.date, optional): The minimum date for filtering the data. Defaults to None.
        """
        if not min_date and stage != 'preprocessing':
            min_date = self.start_date

        super().save_parquet(df, stage, saving_mode, min_date=min_date)
