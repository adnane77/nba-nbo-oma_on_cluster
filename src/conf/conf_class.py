#%%
from utils import extract_interval_path, get_extraction_date, get_last_table_extract
import datetime
from pyspark.sql.types import *
import pyspark.sql.functions as F
#from google.cloud import storage
#from fs.hdfsstorage import HdfsStorage
# import gcsfs
from fs.hdfsclient import HDFSKerberos

from fs.filesystem import FileSystem
from common.hardcoded import Environment
from common.utils import Utils

import re


#%%
class Table_nba_nbo():
    # TODO use list or dict ??
    # TODO if nan is always deal wtih 0 delete it from dict
    TABLE_DICT = {
        'msisdn_base': {
            'csv_delimiter': '|',
            'value_nan': 0,
            'date_column': 'date_event',
            'drop_columns': '',
            'struct_type': {'msisdn': LongType(),
                            'bill_cycle': LongType(),
                            'date_event': StringType(),
                            'status': StringType(),
                            'acquisition_channel': StringType()}
        },
        'traffic_data': {
            'csv_delimiter': '|',
            'value_nan': 0,
            'date_column': 'day',
            'drop_columns': ['volume_data'],
            'struct_type': {'msisdn': LongType(),
                            'day': StringType(),
                            'volume_data': DoubleType()}
        },
        'traffic_sms': {
            'csv_delimiter': '|',
            'value_nan': 0,
            'date_column': 'ID_DIA',
            'drop_columns': '',
            'struct_type': {'MSISDN': LongType(),
                            'ID_DIA': StringType(),
                            'NBR_OUT': LongType(),
                            'NBR_IN': LongType()}
        },
        'traffic_voice_in': {
            'csv_delimiter': '|',
            'value_nan': 0,
            'date_column': 'ID_DIA',
            'drop_columns': '',
            'struct_type': {'TELEFONO_DESTINO': LongType(),
                            'ID_DIA': StringType(),
                            'NBRE_ORANGE_MOBILE': LongType(),
                            'NBRE_ORANGE_FIXE': LongType(),
                            'NBRE_IAM_MOBILE': LongType(),
                            'NBRE_IAM_FIXE': LongType(),
                            'NBRE_INWI_MOBILE': LongType(),
                            'NBRE_INWI_FIXE': LongType(),
                            'NBRE_INTER': LongType(),
                            'SECONDES_ORANGE_MOBILE': LongType(),
                            'SECONDES_ORANGE_FIXE': LongType(),
                            'SECONDES_IAM_MOBILE': LongType(),
                            'SECONDES_IAM_FIXE': LongType(),
                            'SECONDES_INWI_MOBILE': LongType(),
                            'SECONDES_INWI_FIXE': LongType(),
                            'SECONDES_INTER': LongType()}
        },
        'traffic_voice_out': {
            'csv_delimiter': '|',
            'value_nan': 0,
            'date_column': 'date',
            'drop_columns': '',
            'struct_type': {'msisdn': LongType(),
                            'date': StringType(),
                            'count_call_out_orange_mobile': LongType(),
                            'count_call_out_orange_fixe': LongType(),
                            'count_call_out_iam_mobile': LongType(),
                            'count_call_out_iam_fixe': LongType(),
                            'COUNT_CALL_OUT_INWI_MOBILE': LongType(),
                            'COUNT_CALL_OUT_INWI_FIXE': LongType(),
                            'COUNT_CALL_OUT_INTERNATIONAL': LongType(),
                            'COUNT_CALL_OUT_AUTRE': LongType(),
                            'DUR_CALL_OUT_ORANGE_MOBILE': LongType(),
                            'DUR_CALL_OUT_ORANGE_FIXE': LongType(),
                            'DUR_CALL_OUT_IAM_MOBILE': LongType(),
                            'DUR_CALL_OUT_IAM_FIXE': LongType(),
                            'DUR_CALL_OUT_INWI_MOBILE': LongType(),
                            'DUR_CALL_OUT_INWI_FIXE': LongType(),
                            'DUR_CALL_OUT_INTERNATIONAL': LongType(),
                            'DUR_CALL_OUT_AUTRE': LongType()}
        },
        'refill': {
            'csv_delimiter': '|',
            'value_nan': 0,
            'date_column': 'refill_date',
            'drop_columns': ['refill_amount'],
            'struct_type': {'msisdn': LongType(),
                            'refill_date': StringType(),
                            'channel2': StringType(),
                            'refill_type': StringType(),
                            'segment1': StringType(),
                            'segment2': StringType(),
                            'rate_plan': StringType(),
                            'refill_amount': LongType()}
        },
        'sc_complement': {
            'csv_delimiter': '|',
            'value_nan': 0,
            # TODO let none oor put date since it's created into preprocessing
            'date_column': None,
            'drop_columns': '',
            'struct_type': {'msisdn': LongType(),
                            'code_plan': LongType(),
                            'plan_tarifaire': StringType(),
                            'mode_paiement': StringType()}
        },
        'sc_change': {
            'csv_delimiter': '|',
            'value_nan': 0,
            'date_column': 'date_changement',
            'drop_columns': '',
            'struct_type': {'msisdn': LongType(),
                            'cuse_cust_id': LongType(),
                            'date_changement': StringType(),
                            'ancien_plan': LongType(),
                            'ancien_plan_tarifaire': StringType(),
                            'nouveau_plan': LongType(),
                            'nouveau_plan_tarifaire': StringType()}
        },
        # 'complaints':{
        #     'csv_delimiter':';',
        #     'value_nan':0,
        #     'date_column':None,
        #     'drop_columns':'',
        #     'struct_type':{ 'msisdn': LongType(),
        #         'code_plan': LongType(),
        #         'plan_tarifaire': StringType(),
        #         'mode_paiement': StringType()}
        #     },
        'adm': {
            'csv_delimiter': ';',
            'value_nan': 0,
            'date_column': '',
            'drop_columns': '',
            'struct_type': {'msisdn': LongType(),
                            'TAC': StringType()}
        },
        # TODO put it somewhere esle 
        'sc_merge': {
            'csv_delimiter': ';',
            'value_nan': 0,
            'date_column': 'date',
            'drop_columns': '',
            'struct_type': {'msisdn': LongType(),
                            'cuse_cust_id': LongType(),
                            'date_changement': StringType(),
                            'ancien_plan': LongType(),
                            'ancien_plan_tarifaire': StringType(),
                            'nouveau_plan': LongType(),
                            'nouveau_plan_tarifaire': StringType()}
        },
        'traffic_voice': {
            'drop_columns': ['NBRE_ORANGE_MOBILE', 'NBRE_ORANGE_FIXE', 'NBRE_IAM_MOBILE', 'NBRE_IAM_FIXE',
                             'NBRE_INWI_MOBILE', 'NBRE_INWI_FIXE', 'NBRE_INTER', 'SECONDES_ORANGE_MOBILE',
                             'SECONDES_ORANGE_FIXE', 'SECONDES_IAM_MOBILE', 'SECONDES_IAM_FIXE',
                             'SECONDES_INWI_MOBILE', 'SECONDES_INWI_FIXE', 'SECONDES_INTER',
                             'count_call_out_orange_mobile', 'count_call_out_orange_fixe',
                             'count_call_out_iam_mobile',
                             'count_call_out_iam_fixe']
        },
        'traffic_voice_in_out': {}
    }

    # TODO use back followong var for production environment and delete second one
    # TODO put  back old function to generate it
    # GCP_PATH = {
    #     'raw-data':{'path':''},
    #     'preprocessing':{'path':''},
    #     'features-engineering':{'path':''},
    #     'merge-features':{'path':''},
    # }

    # GCP_PATH = {
    #     'raw-data':{'path':''},
    #     'preprocessing':{'path':''},
    #     'features-engineering':{'path':''},
    #     'merge-features':{'path':''},
    # }

    GCP_PATH = {
        'raw-data': {'path': '',
                     'suffix': '',
                     'prefix': 'gs://nba-nbo-'},
        'preprocessing': {'path': '',
                          'suffix': '',
                          'prefix': 'gs://nba-nbo-'},
        'feature_eng': {'path': '',
                        'suffix': '/final',
                        'prefix': 'gs://nba-nbo-use-cases-prod/campaign-1/'},
        'merge_features': {'path': '',
                           'suffix': '/final',
                           'prefix': 'gs://nba-nbo-use-cases-prod/campaign-1/'},
    }

    # TODO to delete if not use in feat_eng
    # FEATURE_TABLE_SUM = {
    #     'traffic_data':{
    #         # 'col':['volume_data'],
    #         # 'functions':['VOLUME','IS_DAYS_NO']
    #         'VOLUME':['volume_data'],
    #         'IS_DAY_NO':['volume_data']

    #     },
    #     'refill':{
    #         'IS_REFILL':['refill_amount'],
    #         'VOLUME':['refill_amount']
    #     },
    #     'traffic_voice_in':{
    #         'COUNT':['NBRE_'],
    #         'DUR':['SECONDES_'],
    #         'IS_DAY_NO':[]
    #     },
    #     'traffic_voice_out':{
    #         'COUNT':['COUNT_'],
    #         'DUR':['DUR_'],
    #         'IS_DAY_NO':[]
    #     },
    #     'traffic_voice':{
    #         'COUNT':[],
    #         'DUR':[],
    #         'IS_DAY_NO':[]
    #     },
    #     'traffic_sms_in':{
    #         'COUNT':['NBR_IN'],
    #         'IS_DAY_NO':['NBR_IN']
    #     },
    #     'traffic_sms_out':{
    #         'COUNT':['NBR_OUT'],
    #         'IS_DAY_NO':['NBR_IN']
    #     },
    #     'traffic_sms':{
    #         'COUNT':['NBR_IN','NBR_OUT'],
    #         'IS_DAY_NO':['NBR_IN']
    #     }

    # }

    # TODO deal with columns to drop -> ADD to dict ???
    # TODO see if make sense to add today inside of some function like end_date = exraction_date with extraction_date as TODAY_DATE - datetime.timedelta(days=1)
    TODAY_DATE = datetime.date.today()

    # EXCLUDE_PATH = ['merge-features']
    EXCLUDE_PATH = ['merge_features']

    def __init__(self, today_date=None):
        """_summary_

        Args:
            today_date (_type_, optional): _description_. Defaults to None.
        """

        self.generate_bucket_path
        self.add_path_by_table
        if today_date:
            self.TODAY_DATE = today_date
        # TODO add property to update extraction date from one of the file
        # TODO comment following once extraction is preprocess with one day delay put back 2 days
        # self.extraction_date = self.TODAY_DATE - datetime.timedelta(days=2)
        # self.extraction_date = self.TODAY_DATE - datetime.timedelta(days=3)
        self.extraction_date = self.TODAY_DATE

    @property
    def generate_bucket_path(self):
        prefix_path = 'gs://nba-nbo-'
        for keys in self.GCP_PATH.keys():
            # TODO use back followong var for production environment and delete second one 
            # self.GCP_PATH[keys]['path'] = '{}{}/'.format(prefix_path,keys)
            self.GCP_PATH[keys]['path'] = '{}{}/'.format(self.GCP_PATH[keys]['prefix'], keys)

        return self.GCP_PATH

    @property
    def add_path_by_table(self):
        keys_dict = set(self.GCP_PATH.keys())
        excludes = set(self.EXCLUDE_PATH)
        for keys_table in self.TABLE_DICT.keys():
            for keys_path in keys_dict.difference(excludes):
                # TODO use back followong var for production environment and delete second one 
                # self.TABLE_DICT[keys_table][keys_path] = '{}{}'.format(self.GCP_PATH[keys_path]['path'],keys_table)
                if keys_path != 'feature_eng':
                    self.TABLE_DICT[keys_table][keys_path] = '{}{}{}'.format(self.GCP_PATH[keys_path]['path'],
                                                                             keys_table,
                                                                             self.GCP_PATH[keys_path]['suffix'])
                else:
                    self.TABLE_DICT[keys_table]['features-engineering'] = '{}{}{}'.format(
                        self.GCP_PATH[keys_path]['path'], keys_table, self.GCP_PATH[keys_path]['suffix'])

        return self.TABLE_DICT

    @property
    def update_date_columns(self):
        for keys_table in self.TABLE_DICT.keys():
            self.TABLE_DICT[keys_table]['date_column'] = 'date'

    def get_table_schema(self, table_name):
        """_retrieve as a StructType list of columns of table using struct_type information_

        Args:
            table_name (_string_): _name of table _

        Returns:
            _StrucType_: _schema of table_
        """
        table_schema = StructType(
            [StructField(keys, values) for keys, values in self.TABLE_DICT[table_name]['struct_type'].items()]
        )
        return table_schema

    # TODO is need to use following function as property define self.end_date self.duration

    def create_interval_path(self, end_date, duration, bucket_name, table_name=None):
        '''Use extract_intervam_path() from utils.py to generate path for duration choose for specific folder and specific table if table_name is define
            Paths are added directy into self.TABLE_DICT
        Args:
            end_date (_date_): _last date of interval_
            duration (_integer_): _duration in days_
            bucket_name (_string_): _bucket name where we need interval_
            table_name (_string_, optional): _if we want to update path only for one table_. Defaults to None.
        '''
        interval_paths = extract_interval_path(end_date, duration)
        if table_name:
            interval_paths = ['{}/{}'.format(self.TABLE_DICT[table_name][bucket_name], path_) for path_ in
                              interval_paths]

            self.TABLE_DICT[table_name][bucket_name] = interval_paths
        else:
            for keys, values in self.TABLE_DICT.items():
                table_path = ['{}/{}'.format(self.TABLE_DICT[keys][bucket_name], path_) for path_ in interval_paths]
                self.TABLE_DICT[keys][bucket_name] = table_path

    # TODO check if it make more sense to use by table as a function or keep it as property
    @property
    def add_last_extract_file_path(self):
        keys_dict = set(self.TABLE_DICT.keys())
        excludes = set(['sc_merge', 'traffic_voice', 'traffic_voice_in_out'])

        for keys_table in keys_dict.difference(excludes):
            file_name = get_last_table_extract(self.GCP_PATH['raw-data']['path'], keys_table, self.extraction_date)
            self.TABLE_DICT[keys_table]['raw-data'] = '{}/{}.csv'.format(self.TABLE_DICT[keys_table]['raw-data'],
                                                                         file_name)

        return self.TABLE_DICT

        # PREPROCESSING

    # TODO create var to differentiate duration (change as observation time or wndow) historical_depth
    def preprocessing_interval_path_table(self, end_date, duration, table_name):
        '''Use create_interval_path() for bucket preprocessing for a specific table define by table_name
        '''
        self.create_interval_path(end_date, duration, bucket_name='preprocessing', table_name=table_name)

    def generate_preproc_path_ini(self, table_name, step):
        # TODO remove .parquet
        return '{}/temp/preproc_{}'.format(self.TABLE_DICT[table_name]['preprocessing'], str(step))
        # return f"gs://nba-nbo-use-cases-prod/{table_name}/test/preproc_{str(step)}.parquet/initial-training"

    # FEATURES ENGINEERING
    def features_engineering_interval_path(self, end_date, duration):
        '''Use create_interval_path() for bucket features-engineering for all tables
        '''
        self.create_interval_path(end_date, duration, bucket_name='features-engineering')


# %%
class Trigger_nba_nbo(Table_nba_nbo):
    # TODO exclude preprocessing ???
    EXCLUDE_PATH = ['prediction']

    GCP_PATH = {
        'raw-data': {'path': '',
                     'bucket': '',
                     'suffix': '',
                     'prefix': ''},
        'preprocessing': {'path': '',
                          'bucket': '',
                          'suffix': '',
                          'prefix': ''},
        'features-engineering': {'path': '',
                                 'bucket': '',
                                 'suffix': '',
                                 'prefix': ''},
        'merge-features': {'path': '',
                           'bucket': '',
                           'suffix': '',
                           'prefix': ''},
        'prediction-churn': {'path': '',
                             'bucket': '',
                             'suffix': '',
                             'prefix': ''}
    }

    def __init__(self, today_date=None):
        super().__init__(today_date)
        # print('test')    

    @property
    def generate_bucket_path(self):
        super().generate_bucket_path
        for keys in self.GCP_PATH.keys():
            self.GCP_PATH[keys]['bucket'] = 'trigger_{}'.format(keys)

        return self.GCP_PATH

    # TODO to test
    # def trigger_pipeline(self,bucket_name):
    #     """_trigger cloud function by uploading SUCCESS file into triggering's bucket associated to a pipeline_
    #
    #     Args:
    #         bucket_name (_string_): _bucket name of pipeline to trigger_
    #         suffix (str, optional): _description_. Defaults to ''.
    #     """
    #     # Set up Google Storage
    #     storage_client = storage.Client()
    #     bucket = storage_client.bucket(bucket_name)
    #
    #     #storage_client = FileSystem.getFileSystem()
    #
    #     #blobs = storage_client.ls("{}/{}".format(Environment.raw_data_path, self.name), prefix=self.name)
    #
    #     # Trigger we want to add
    #     trigger_path ='_SUCCESS_{}'.format(str(self.TODAY_DATE))
    #
    #     name = bucket.blob(trigger_path)
    #     name.upload_from_string("")

    def trigger_pipeline(self, bucket_name):
        hdfs_client = HDFSKerberos()
        hdfs_base_path = "{}/".format(Environment.raw_data_path)

        trigger_path = "{}_SUCCESS_{}".format(hdfs_base_path, str(self.TODAY_DATE))
        # Create an empty file in HDFS at the specified path
        hdfs_client.write(trigger_path, data='', overwrite=True)


#%%
class Features_nba_nbo(Table_nba_nbo):
    TABLE_DICT = {
        'traffic_data': {

        },
        'refill': {

        },
        'traffic_voice_in': {

        },
        'traffic_voice_out': {

        },
        'traffic_voice': {

        },
        'traffic_sms_in': {

        },
        'traffic_sms_out': {

        },
        'traffic_sms': {

        }

    }

    FEATURES_TABLE_SUM = {
        'traffic_data': {
            # 'col':['volume_data'],
            # 'functions':['VOLUME','IS_DAYS_NO']
            'VOLUME': ['volume_data'],
            'IS_DAY_NO': ['volume_data']

        },
        'refill': {
            'IS_REFILL': ['refill_amount'],
            'VOLUME': ['refill_amount']
        },
        'traffic_voice_in': {
            'COUNT': ['NBRE_'],
            'DUR': ['SECONDES_'],
            'IS_DAY_NO': []
        },
        'traffic_voice_out': {
            'COUNT': ['COUNT_'],
            'DUR': ['DUR_'],
            'IS_DAY_NO': []
        },
        'traffic_voice': {
            'COUNT': [],
            'DUR': [],
            'IS_DAY_NO': []
        },
        'traffic_sms_in': {
            'COUNT': ['NBR_IN'],
            'IS_DAY_NO': ['NBR_IN']
        },
        'traffic_sms_out': {
            'COUNT': ['NBR_OUT'],
            'IS_DAY_NO': ['NBR_IN']
        },
        'traffic_sms': {
            'COUNT': ['NBR_IN', 'NBR_OUT'],
            'IS_DAY_NO': ['NBR_IN']
        }

    }

    # TODO exclude preprocessing ???
    EXCLUDE_PATH = ['merge-features', 'raw-data']

    def __init__(self, today_date=None):
        super().__init__(today_date)
        print('test')

# %%
# agent_features = Features_nba_nbo()
# # %%
# agent_features.TABLE_DICT
# %%
# agent_table = Table_nba_nbo()

# # %%
# path_pr
