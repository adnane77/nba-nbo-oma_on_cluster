import datetime


class Environment:
    """
    Class representing the environment configuration.

    Attributes:
       - extraction_start_date (datetime.date): The start date for data extraction.
       - raw_data_path (str): The path for raw data storage on Google Cloud Storage (GCS).
       - preprocessing_path (str): The path for preprocessed data storage on GCS.
       - feat_eng_path (str): The path for feature engineering data storage on GCS.
       - merge_features_path (str): The path for merged features data storage on GCS.
       - training_path (str): The path for storing the training dataset on GCS.
       - testing_path (str): The path for storing the testing dataset on GCS. (Note: This is a dummy bucket.)
       - cg_tg_path (str): The path for a churn use case on GCS.
       - today_date (datetime.date): The current date.
       - extraction_end_date (datetime.date): The end date for data extraction.

    Note:
        - `extraction_start_date` and `extraction_end_date` can be updated to control the data extraction range.
    """
    # GCP bucket
    spark = None
    fs = "local"
    base_path = '/user/op_user1/churn/data/'
    data_path_root = '/user/op_user1/churn/data/'
    raw_data_path = '/user/op_user1/churn/data/nba-nbo-raw-data'
    preprocessing_path = '/user/op_user1/churn/data/nba-nbo-preprocessing'
    #feat_eng_path = '/user/op_user1/churn/data/nba-nbo-features-engineering--refactor'
    feat_eng_path = '/user/op_user1/churn/data/nba-nbo-refactor-distincts'
    merge_features_path = '/user/op_user1/churn/data/nba-nbo-merge-features-refactor'
    training_path = '/user/op_user1/churn/data/nba-nbo-training-set'
    model_churn = '/churn/data/models_churn'
    cg_tg_path = '/user/op_user1/churn/data/cg-tg_churn'
    churn_campaign = '/churn/data/nba-nbo-use-cases-prod'
    tac_dict_path = "/user/op_user1/churn/data/adm-features-test/admData1.parquet/"
    # dummy bucket below from any type of test
    testing_path = '/user/op_user1/churn/data/nba-nbo-testing'

    # End date of extraction to use
    #today_date = datetime.date.today()20250202
    today_date = datetime.date(2025, 6, 22)
    historical_depth = 7
    # get last wednesday
    days_diff_last_wednesday = (today_date.weekday() - 2) % 7
    #extraction_end_date = today_date - datetime.timedelta(days=days_diff_last_wednesday)
    extraction_end_date = datetime.date(2025, 6, 22)
    # trigger pipeline bucket
    trigger_features_creation_old = 'features-engineering'
    trigger_prediction_churn = 'prediction-churn'

    # GCP service account
    service_account_dataproc = 'nba-nbo-dataproc@ojo-data-squad.iam.gserviceaccount.com'
    project_id_gcp = 'ojo-data-squad'

    # Date to use for init of pipeline for table with montly aggreegation of raw-data as Most_Used_Cell or Network KPI
    min_date = datetime.date(2024, 10, 1)
    max_date = datetime.date(2025,  6, 22)

    # Training variable TODO create TrainingAttribute class  ??
    bucket_name_training_set = 'nba-nbo-training-set'
    prefix_training_set = 'all_training_set_2025-05-16/year={year}/month={month}/'
    training_date = [(2024, 10), (2025, 2)]  # use as a border start date to end date : two values are expected
    testing_date = [(2025, 3), (2025, 3)]  # use as a border start date to end date : two values are expected
    tuning_batch_border = 1
    tuning_batch_len = 2
    batch_size = 2
    target_size = 26000

    # Model index variable
    index_V2 = 2
    index_regular = '2_2_regular'
    index_all = '2_2'
    index_yoxo = '2_2_yoxo'
    version_in_prod = [index_V2, index_all]
    campaign_dict = {
        'regular': {'model_version': index_all,
                    'type_offer': None},
        'yoxo': {'model_version': index_all,
                 'type_offer': 'yoxo'},
        'regular_previous': {'model_version': index_V2,
                             'type_offer': None}
    }

    # Plan code variable to be updated using sc_dict if necessary
    plan_dar_box = [620, 723, 724, 725, 736, 549, 548, 727, 791, 758, 783]
    plan_to_exclude = [490, 621] + plan_dar_box
    plan_yoxo = [792, 763, 793, 762, 781, 764, 794,721, 722, 728]

class MSISDN_base:
    """
    Class representing the MSISDN base configuration.

    Attributes:
       - path (str): The path to the CSV file containing the MSISDN base data on Google Cloud Storage (GCS).
       - path_to_save (str): The path on GCS to save the processed MSISDN base data.
       - allowed_nans (float): The threshold for allowed NaN values in the data (0.001 represents 0.1%).
       - dtypes (dict): A dictionary specifying data types for certain columns, e.g., {'msisdn': 'int', 'bill_cycle': 'int'}.
       - concise_status_names (dict): A dictionary mapping long status names to shorter abbreviations for concise representation.
       - cols_to_keep (list): A list of column names to keep in the processed data.
       - MSISDN_activation_date_threshold (float): The threshold for the activation date of MSISDNs (0.01 represents 1%).
       - MSISDN_multi_eod_threshold (float): The threshold for multiple end-of-day events for MSISDNs (0.01 represents 1%).
       - MSISDN_multi_eod_tbd_threshold (float): The threshold for multiple end-of-day TBD events for MSISDNs (0.01 represents 1%).
       - MSISDN_after_status_threshold (float): The threshold for the occurrence of events after a specific status (0.01 represents 1%).
       - MSISDN_starting_SUSP_S01_threshold (float): The threshold for starting SUSP events with S01 status (0.05 represents 5%).
       - MSISDN_starting_SUSP_S03_threshold (float): The threshold for starting SUSP events with S03 status (0.05 represents 5%).
       - grp_cols (list): A list of column names to group data for processing.
       - label_status (str): The label status used for the MSISDN base data.
       - begin_date (str): The start date for data processing (in 'yyyy-mm-dd' format).
       - end_date (str): The end date for data processing (in 'yyyy-mm-dd' format).
       - max_days_SUSP_S01 (int): The maximum number of days for SUSP S01 status.
       - output_path (str): The path on GCS to store the processed data in Parquet format.
    """

    path = '/user/op_user1/churn/data/nba-nbo-raw-data/msisdn_base/msisdn_base_20250101.csv'
    path_to_save = '/user/op_user1/churn/data/nba-nbo-use-cases-prod/msisdn_base'
    allowed_nans = 0.001
    dtypes = {'msisdn': "int",
              'bill_cycle': "int"}
    concise_status_names = {'SUSPENSION': 'SUSP',
                            'REHABILITATION': 'REHAB',
                            'DEACTIVATION': 'DEACTIV',
                            'RÃ©siliation': 'RESIL',
                            'ACTIVATION': 'ACTIV'
                            }
    cols_to_keep = ['msisdn', 'date', 'status_new', 'date_ACTIV', 'bill_cycle', 'co_id']
    MSISDN_activation_date_threshold = 0.01
    MSISDN_multi_eod_threshold = 0.01
    MSISDN_multi_eod_tbd_threshold = 0.01
    MSISDN_after_status_threshold = 0.01
    MSISDN_starting_SUSP_S01_threshold = 0.05
    MSISDN_starting_SUSP_S03_threshold = 0.05
    grp_cols = ["msisdn", "date", "date_ACTIV", "bill_cycle", 'acquisition_channel']
    label_status = 'RESIL'
    begin_date = '2024-10-01'
    end_date = '2025-01-08'
    max_days_SUSP_S01 = 78
    output_path = '/user/op_user1/churn/data/nba-nbo-use-cases-prod/df.parquet'


class SC_conf:
    """
    Class representing the SC (Service Class) configuration.

    Attributes:
       - sc_merge_MSISDN (str): The column name to be used as the key for merging SC data by MSISDN.
       - sc_merge_DATE (str): The column name to be used as the key for merging SC data by date.
       - input_paths_sc_change_ini (list): A list of paths on Google Cloud Storage (GCS) containing SC change data files.
       - input_path_sc_complement_ini (str): The path on GCS to the SC complement data file.
       - offer_dict_path (str): The path on GCS to the OMA (Open Mobile Alliance) SC dictionary.

    Note:
        - `sc_merge_MSISDN` and `sc_merge_DATE` specify the columns to use for merging SC data during processing.
        - The `input_paths_sc_change_ini` attribute contains a list of paths to different SC change data files on GCS.
        - `input_path_sc_complement_ini` specifies the path to the SC complement data file on GCS.
        - `offer_dict_path` is the path to the SC dictionary file on GCS.
    """

    sc_merge_MSISDN = 'msisdn'
    sc_merge_DATE = 'date'
    input_paths_sc_change_ini = [#'/user/op_user1/churn/data/mor-datasqaud/data/sc_charge_20220726.csv',
                                 # '/user/op_user1/churn/data/mor-datasqaud/data/sc_charge_20220725.csv',
                                 # '/user/op_user1/churn/data/mor-datasqaud/data/sc_change_20220915.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20220915_20221002.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20221003_20221022.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20221023_20221108.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20221109_20221121.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20221122_20221208.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20221209_20221222.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20221223_20230108.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230109_20230122.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230123_20230208.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230209_20230215.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230216_20230222.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230223_20230301.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230302_20230308.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230309_20230315.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230309_20230323.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230322_20230329.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230330_20230405.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230406_20230412.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230413_20230420.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230420_20230426.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230427_20230503.csv',
                                 # '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/20230504_20230510.csv',
                                 '/user/op_user1/churn/data/nba-nbo-raw-data/sc_change/sc_change_20240523_20240529.csv'
                                 ]
    input_path_sc_complement_ini = '/user/op_user1/churn/data/nba-nbo-raw-data/sc_complement/sc_complement_20240529.csv'
    offer_dict_path = '/user/op_user1/churn/data/sc_dict/OMA_sc_dict_v2.csv'


class AdmConf:
    """
    Class representing the ADM (Access Device Management) configuration.

    Attributes:
       - path (str): The base path on Google Cloud Storage (GCS) for raw data storage.
       - tac_dict_path (str): The path on GCS to the ADM data dictionary stored in Parquet format.
       - adm_dates (list): A list of dates representing specific ADM data dates.
       - path_to_save (str): The path on GCS to save the processed ADM data.

    Note:
        - The `tac_dict_path` attribute points to the location of the ADM data dictionary stored in Parquet format.
        - The `adm_dates` attribute contains a list of specific dates corresponding to ADM data.
    """

    path = "/user/op_user1/churn/data/nba-nbo-raw-data"
    tac_dict_path = "/user/op_user1/churn/data/adm-features-test/admData1.parquet/"
    #adm_dates = ['2022-10-02', '2022-10-22', '2022-11-08', '2022-11-21', '2022-12-08', '2022-12-22', '2023-01-08',
    #             '2023-01-22']
    adm_dates = ['2024-03-06', '2024-05-29', '2024-06-05', '2024-06-26', '2024-07-04']

    path_to_save = '/user/op_user1/churn/data/nba-nbo-use-cases-prod/adm'


class FeatureExtraction:
    """
    Class representing the configuration for feature extraction.

    Attributes:
       - col_MSISDN (str): The column name representing the MSISDN (Mobile Subscriber Integrated Services Digital Network Number).
       - col_DATE (str): The column name representing the date.
       - temp_start_streak (str): Temporary column name representing the start of a streak.
       - temp_streak_id (str): Temporary column name representing the streak ID.
       - temp_streak_counter (str): Temporary column name representing the streak counter.
       - temp_streak_counter_0 (str): Temporary column name representing the streak counter with value 0.
       - cols_to_drop_by_table (dict): A dictionary containing lists of column names to drop for each table during feature extraction.

    Note:
        - The `cols_to_drop_by_table` attribute specifies the columns to drop for each table during feature extraction.
    """

    col_MSISDN = 'msisdn'
    col_DATE = 'date'
    temp_start_streak = "temp_start_streak"
    temp_streak_id = "temp_streak_id"
    temp_streak_counter = "temp_streak_counter"
    temp_streak_counter_0 = "temp_streak_counter_0"
    cols_to_drop_training = ['streak_counter']


# TODO check if all new feature has been taken in consideration
class PostProcessing:
    """
    Class representing the configuration for post-processing after feature extraction.

    Attributes:
       - date (str): The column name representing the date.
       - activ_date (str): The column name representing the activation date.
       - cols_to_fillna_0 (list): A list of column names for which NaN values will be filled with 0.
       - cols_to_fillna_1 (list): A list of column names for which NaN values will be filled with 1.
       - cols_to_fillna_90 (list): A list of column names for which NaN values will be filled with 90.
       - cols_to_fillna_60 (list): A list of column names for which NaN values will be filled with 60.
       - cols_to_fillna_30 (list): A list of column names for which NaN values will be filled with 30.
       - days_no_traffic_cols (list of tuples): A list of tuples containing column names and their corresponding days to fill NaN values.
       - max_days_no_traffic_cols (list of tuples): A list of tuples containing column names and their corresponding maximum days to fill NaN values.

    Note:
        - The attributes `cols_to_fillna_0`, `cols_to_fillna_1`, `cols_to_fillna_90`, and `cols_to_fillna_60`
          specify the columns for which specific NaN value replacement will be performed.
        - The attributes `days_no_traffic_cols` and `max_days_no_traffic_cols` contain column names and their respective days to fill NaN values based on certain conditions.
    """

    date = "date"
    activ_date = "ACTIV_date"
    cols_to_fillna_0 = ['AVG_COUNT_TRAFFIC_VOICE_OUT_M-3', 'AVG_COUNT_TRAFFIC_VOICE_OUT_M-2',
                        'AVG_COUNT_TRAFFIC_VOICE_OUT_M-1', 'EVOL_COUNT_TRAFFIC_VOICE_OUT_M-2_vs_M-3',
                        'EVOL_COUNT_TRAFFIC_VOICE_OUT_M-1_vs_M-2', 'AVG_DUR_TRAFFIC_VOICE_OUT_M-3',
                        'AVG_DUR_TRAFFIC_VOICE_OUT_M-2', 'AVG_DUR_TRAFFIC_VOICE_OUT_M-1',
                        'EVOL_DUR_TRAFFIC_VOICE_OUT_M-2_vs_M-3', 'EVOL_DUR_TRAFFIC_VOICE_OUT_M-1_vs_M-2',
                        'EVOL_DAYS_NO_TRAFFIC_VOICE_OUT_M-2_vs_M-3', 'EVOL_DAYS_NO_TRAFFIC_VOICE_OUT_M-1_vs_M-2',
                        'AVG_COUNT_TRAFFIC_VOICE_IN_M-3', 'AVG_COUNT_TRAFFIC_VOICE_IN_M-2',
                        'AVG_COUNT_TRAFFIC_VOICE_IN_M-1', 'EVOL_COUNT_TRAFFIC_VOICE_IN_M-2_vs_M-3',
                        'EVOL_COUNT_TRAFFIC_VOICE_IN_M-1_vs_M-2', 'AVG_DUR_TRAFFIC_VOICE_IN_M-3',
                        'AVG_DUR_TRAFFIC_VOICE_IN_M-2', 'AVG_DUR_TRAFFIC_VOICE_IN_M-1',
                        'EVOL_DUR_TRAFFIC_VOICE_IN_M-2_vs_M-3', 'EVOL_DUR_TRAFFIC_VOICE_IN_M-1_vs_M-2',
                        'EVOL_DAYS_NO_TRAFFIC_VOICE_IN_M-2_vs_M-3', 'EVOL_DAYS_NO_TRAFFIC_VOICE_IN_M-1_vs_M-2',
                        'AVG_COUNT_TRAFFIC_VOICE_M-3', 'AVG_COUNT_TRAFFIC_VOICE_M-2', 'AVG_COUNT_TRAFFIC_VOICE_M-1',
                        'EVOL_COUNT_TRAFFIC_VOICE_M-2_vs_M-3', 'EVOL_COUNT_TRAFFIC_VOICE_M-1_vs_M-2',
                        'AVG_DUR_TRAFFIC_VOICE_M-3', 'AVG_DUR_TRAFFIC_VOICE_M-2', 'AVG_DUR_TRAFFIC_VOICE_M-1',
                        'EVOL_DUR_TRAFFIC_VOICE_M-2_vs_M-3', 'EVOL_DUR_TRAFFIC_VOICE_M-1_vs_M-2',
                        'EVOL_DAYS_NO_TRAFFIC_VOICE_M-2_vs_M-3', 'EVOL_DAYS_NO_TRAFFIC_VOICE_M-1_vs_M-2',
                        'AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_M-3', 'AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_M-2',
                        'AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_M-1', 'EVOL_AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_M-2_vs_M-3',
                        'EVOL_AVG_COUNT_TRAFFIC_VOICE_OUT_vs_IN_M-1_vs_M-2', 'AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_M-3',
                        'AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_M-2', 'AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_M-1',
                        'EVOL_AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_M-2_vs_M-3',
                        'EVOL_AVG_DUR_TRAFFIC_VOICE_OUT_vs_IN_M-1_vs_M-2', 'AVG_COUNT_TRAFFIC_SMS_OUT_M-3',
                        'AVG_COUNT_TRAFFIC_SMS_OUT_M-2', 'AVG_COUNT_TRAFFIC_SMS_OUT_M-1',
                        'EVOL_COUNT_TRAFFIC_SMS_OUT_M-2_vs_M-3', 'EVOL_COUNT_TRAFFIC_SMS_OUT_M-1_vs_M-2',
                        'AVG_COUNT_TRAFFIC_SMS_IN_M-3', 'AVG_COUNT_TRAFFIC_SMS_IN_M-2', 'AVG_COUNT_TRAFFIC_SMS_IN_M-1',
                        'EVOL_COUNT_TRAFFIC_SMS_IN_M-2_vs_M-3', 'EVOL_COUNT_TRAFFIC_SMS_IN_M-1_vs_M-2',
                        'EVOL_DAYS_NO_TRAFFIC_SMS_OUT_M-2_vs_M-3', 'EVOL_DAYS_NO_TRAFFIC_SMS_OUT_M-1_vs_M-2',
                        'EVOL_DAYS_NO_TRAFFIC_SMS_IN_M-2_vs_M-3', 'EVOL_DAYS_NO_TRAFFIC_SMS_IN_M-1_vs_M-2',
                        'AVG_COUNT_TRAFFIC_SMS_M-3', 'AVG_COUNT_TRAFFIC_SMS_M-2', 'AVG_COUNT_TRAFFIC_SMS_M-1',
                        'EVOL_COUNT_TRAFFIC_SMS_M-2_vs_M-3', 'EVOL_COUNT_TRAFFIC_SMS_M-1_vs_M-2',
                        'EVOL_DAYS_NO_TRAFFIC_SMS_M-2_vs_M-3', 'EVOL_DAYS_NO_TRAFFIC_SMS_M-1_vs_M-2',
                        'AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_M-3', 'AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_M-2',
                        'AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_M-1', 'EVOL_AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_M-2_vs_M-3',
                        'EVOL_AVG_COUNT_TRAFFIC_SMS_OUT_vs_IN_M-1_vs_M-2', 'AVG_VOLUME_TRAFFIC_DATA_M-3',
                        'AVG_VOLUME_TRAFFIC_DATA_M-2', 'AVG_VOLUME_TRAFFIC_DATA_M-1',
                        'EVOL_VOLUME_TRAFFIC_DATA_M-2_vs_M-3', 'EVOL_VOLUME_TRAFFIC_DATA_M-1_vs_M-2',
                        'EVOL_DAYS_NO_TRAFFIC_DATA_M-2_vs_M-3', 'EVOL_DAYS_NO_TRAFFIC_DATA_M-1_vs_M-2',
                        'AVG_COUNT_REFILL_M-3', 'AVG_COUNT_REFILL_M-2', 'AVG_COUNT_REFILL_M-1',
                        'EVOL_VOLUME_REFILL_M-2_vs_M-3', 'EVOL_VOLUME_REFILL_M-1_vs_M-2', 'AVG_VOLUME_REFILL_M-3',
                        'AVG_VOLUME_REFILL_M-2', 'AVG_VOLUME_REFILL_M-1', 'EVOL_VOLUME_REFILL_M-2_vs_M-3',
                        'EVOL_VOLUME_REFILL_M-1_vs_M-2', 'COUNT_SC_CHANGE_M-3', 'COUNT_SC_CHANGE_M-2',
                        'COUNT_SC_CHANGE_M-1', 'COUNT_UPGRADE_VOICE_M-3', 'COUNT_UPGRADE_VOICE_M-2',
                        'COUNT_UPGRADE_VOICE_M-1', 'COUNT_DOWNGRADE_VOICE_M-3', 'COUNT_DOWNGRADE_VOICE_M-2',
                        'COUNT_DOWNGRADE_VOICE_M-1', 'COUNT_UPGRADE_DATA_M-3', 'COUNT_UPGRADE_DATA_M-2',
                        'COUNT_UPGRADE_DATA_M-1', 'COUNT_DOWNGRADE_DATA_M-3', 'COUNT_DOWNGRADE_DATA_M-2',
                        'COUNT_DOWNGRADE_DATA_M-1', 'COUNT_UPGRADE_PRICE_M-3', 'COUNT_UPGRADE_PRICE_M-2',
                        'COUNT_UPGRADE_PRICE_M-1', 'COUNT_DOWNGRADE_PRICE_M-3', 'COUNT_DOWNGRADE_PRICE_M-2',
                        'COUNT_DOWNGRADE_PRICE_M-1', 'DELTA_VOICE_M-3', 'DELTA_VOICE_M-2', 'DELTA_VOICE_M-1',
                        'DELTA_DATA_M-3', 'DELTA_DATA_M-2', 'DELTA_DATA_M-1', 'DELTA_PRICE_M-3', 'DELTA_PRICE_M-2',
                        'DELTA_PRICE_M-1', 'DELTA_VOICE_LATEST_SC_CHANGE_3M', 'DELTA_DATA_LATEST_SC_CHANGE_3M',
                        'DELTA_PRICE_LATEST_SC_CHANGE_3M',
                        'count_cgi_change_M-3', 'count_lac_change_M-3',
                        'count_sac_change_M-3', 'count_cgi_change_M-2',
                        'count_cgi_change_M-1', 'count_lac_change_M-2',
                        'count_lac_change_M-1', 'count_sac_change_M-2',
                        'count_sac_change_M-1'
                        ]

    cols_to_fillna_1 = [
        'AVG_DAYS_NO_TRAFFIC_VOICE_OUT_M-3', 'AVG_DAYS_NO_TRAFFIC_VOICE_OUT_M-2', 'AVG_DAYS_NO_TRAFFIC_VOICE_OUT_M-1',
        'AVG_DAYS_NO_TRAFFIC_VOICE_IN_M-3', 'AVG_DAYS_NO_TRAFFIC_VOICE_IN_M-2', 'AVG_DAYS_NO_TRAFFIC_VOICE_IN_M-1',
        'AVG_DAYS_NO_TRAFFIC_VOICE_M-3', 'AVG_DAYS_NO_TRAFFIC_VOICE_M-2', 'AVG_DAYS_NO_TRAFFIC_VOICE_M-1',
        "AVG_DAYS_NO_TRAFFIC_SMS_OUT_M-3", "AVG_DAYS_NO_TRAFFIC_SMS_OUT_M-2", "AVG_DAYS_NO_TRAFFIC_SMS_OUT_M-1",
        "AVG_DAYS_NO_TRAFFIC_SMS_IN_M-3", "AVG_DAYS_NO_TRAFFIC_SMS_IN_M-3", "AVG_DAYS_NO_TRAFFIC_SMS_IN_M-3",
        "AVG_DAYS_NO_TRAFFIC_SMS_M-3", "AVG_DAYS_NO_TRAFFIC_SMS_M-2", "AVG_DAYS_NO_TRAFFIC_SMS_M-1",
        "AVG_DAYS_NO_TRAFFIC_DATA_M-3", "AVG_DAYS_NO_TRAFFIC_DATA_M-2", "AVG_DAYS_NO_TRAFFIC_DATA_M-1"
    ]
    cols_to_fillna_90 = []

    cols_to_fillna_60 = []

    cols_to_fillna_30 = ["COUNT_STABLE_VOICE_M-1", "COUNT_STABLE_DATA_M-1", "COUNT_STABLE_PRICE_M-1",
                         "COUNT_STABLE_VOICE_M-3", "COUNT_STABLE_DATA_M-3", "COUNT_STABLE_PRICE_M-3",
                         "COUNT_STABLE_VOICE_M-2", "COUNT_STABLE_DATA_M-2", "COUNT_STABLE_PRICE_M-2"]

    days_no_traffic_cols = [("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-3", -60),
                            ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-2", -30),
                            ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-1", 0),
                            ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-3", -60),
                            ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-2", -30),
                            ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-1", 0),
                            ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-3", -60),
                            ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2", -30),
                            ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1", 0),
                            ('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-3', -60),
                            ('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-2', -30),
                            ('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-1', 0),
                            ('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-3', -60),
                            ('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-2', -30),
                            ('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-1', 0), ('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-3', -60),
                            ('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-2', -30), ('MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-1', 0),
                            ('MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-3', -60), ('MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2', -30),
                            ('MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1', 0)
                            ]

    max_days_no_traffic_cols = [
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-2", "MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-3"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-1", "MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_OUT_M-2"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-2", "MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-3"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-1", "MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_IN_M-2"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2", "MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-3"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-1", "MAX_CONSEC_DAYS_NO_TRAFFIC_VOICE_M-2"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-2", "MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-3"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-1", "MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_OUT_M-2"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-2", "MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-3"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-1", "MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_IN_M-2"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-2", "MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-3"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-1", "MAX_CONSEC_DAYS_NO_TRAFFIC_SMS_M-2"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2", "MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-3"),
        ("MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-1", "MAX_CONSEC_DAYS_NO_TRAFFIC_DATA_M-2")]

    cols_to_cast = ['MOST_USED_lac_M-3', 'MOST_USED_lac_M-2', 'MOST_USED_lac_M-1', 'MOST_USED_sac_M-3',
                    'MOST_USED_sac_M-2', 'MOST_USED_sac_M-1']


# TODO all harcoded variable here should be in the entity concerned
class LabelAttributes:
    """
    Class representing the configuration for label attributes.

    Attributes:
       - label_susp_s03 (str): The column name representing the label for susp_s03.
       - temp_is_active (str): A temporary column name representing the active status.
       - temp_days_till_next_bill_date (str): A temporary column name representing days until the next bill date.
       - temp_days_till_next_susp_s03_from_next_bill_active (str): A temporary column name representing days until the next susp_s03 from the next bill active.
       - temp_days_till_next_susp_s03_from_prev_bill_active (str): A temporary column name representing days until the next susp_s03 from the previous bill active.
       - table_name (str): The name of the training set table.
       - msisdn_sups_s03_less_79 (str): The column name representing MSISDN_SUSP_S03_less_79.
       - days_from_campaign (int): The number of days from the campaign.
       - latency (int): The latency value.
       - days_till_next_bill_date (int): The number of days until the next bill date.
       - min_days_till_S03 (int): The minimum number of days until S03.
       - max_days_till_S03 (int): The maximum number of days until S03.
       - days_to_drop_beginning (int): The number of days to drop from the beginning (features look into up to 3 months in the past).
       - days_to_drop_end (int): The number of days to drop from the end (days_till_next_bill_date + max_days_till_S03).
       - year (str): The column name representing the year.
       - month (str): The column name representing the month.
       - bill (str): The column name representing the bill.
       - temp_year_prev (str): A temporary column name representing the previous year.
       - temp_month_prev (str): A temporary column name representing the previous month.
       - temp_year_next (str): A temporary column name representing the next year.
       - temp_month_next (str): A temporary column name representing the next month.
       - cols_next_bill_1 (list): A list of column names representing next bill attributes (year, month, bill).
       - cols_next_bill_2 (list): A list of column names representing previous bill attributes (temp_year_prev, temp_month_prev, bill).
       - cols_next_bill_3 (list): A list of column names representing next bill attributes (temp_year_next, temp_month_next, bill).
       - date (str): The column name representing the date.
       - day (str): The column name representing the day.
       - temp_date_prev (str): A temporary column name representing the previous date.
       - temp_date_next (str): A temporary column name representing the next date.
       - temp_prev_bill_date (str): A temporary column name representing the previous bill date.
       - temp_next_bill_date (str): A temporary column name representing the next bill date.
       - temp_is_susp_s03 (str): A temporary column name representing the suspension status for S03.
       - temp_is_resil (str): A temporary column name representing the resilience status.
       - status (str): The column name representing the status.
       - susp_s03 (str): The value for the SUSP_S03 status.
       - resil (str): The value for the RESIL status.
       - streak_counter (str): The column name representing the streak counter.
       - status_vals (list): A list of possible status values (ACTIV, REHAB_S01, REHAB_S03).
       - temp_date_susp_s03 (str): A temporary column name representing the date for susp_s03.
       - temp_next_susp_s03_date (str): A temporary column name representing the next susp_s03 date.
       - tenure (str): The column name representing the tenure.
    """
    label_susp_s03 = "LABEL_SUSP_S03"
    temp_is_active = "temp_IS_ACTIVE"
    temp_days_till_next_bill_date = "temp_DAYS_TILL_NEXT_BILL_DATE"
    temp_days_till_next_susp_s03_from_next_bill_active = "temp_DAYS_TILL_NEXT_SUSP_S03_FROM_NEXT_BILL_ACTIVE"
    temp_days_till_next_susp_s03_from_prev_bill_active = "temp_DAYS_TILL_NEXT_SUSP_S03_FROM_PREV_BILL_ACTIVE"
    table_name = "training_set"
    msisdn_sups_s03_less_79 = "MSISDN_SUSP_S03_less_79"
    days_from_campaign = 13
    latency = 6

    days_till_next_bill_date = 10
    min_days_till_S03 = 79
    max_days_till_S03 = 88
    days_to_drop_beginning = 90  # features look into up to 3 months in the past
    days_to_drop_end = days_till_next_bill_date + max_days_till_S03

    year = "year"
    month = "month"
    bill = "bill"
    temp_year_prev = "temp_year_prev"
    temp_month_prev = "temp_month_prev"
    temp_year_next = "temp_year_next"
    temp_month_next = "temp_month_next"
    cols_next_bill_1 = [year, month, bill]
    cols_next_bill_2 = [temp_year_prev, temp_month_prev, bill]
    cols_next_bill_3 = [temp_year_next, temp_month_next, bill]
    date = "date"
    day = "day"
    temp_date_prev = "temp_date_prev"
    temp_date_next = "temp_date_next"
    temp_prev_bill_date = "temp_PREV_BILL_DATE"
    temp_next_bill_date = "temp_NEXT_BILL_DATE"
    temp_is_susp_s03 = "temp_IS_SUSP_S03"
    temp_is_resil = "temp_IS_RESIL"
    status = "status"
    susp_s03 = "SUSP_S03"
    resil = "RESIL"
    streak_counter = "streak_counter"
    status_vals = ["ACTIV", "REHAB_S01", "REHAB_S03"]
    temp_date_susp_s03 = "temp_DATE_SUSP_S03"
    temp_next_susp_s03_date = "temp_NEXT_SUSP_S03_DATE"
    tenure = "TENURE"

