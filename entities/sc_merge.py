from data_preparation.data_source import DataSourceOma
from entities.sc_change import ScChange
import datetime


class ScMerge(DataSourceOma):
    """
    Class representing the 'ScMerge' data source.

    Attributes:
        - name (str): The name of the data source.
        - path_to_save (str): The path to save the data source.
        - msisdn (str): The 'msisdn' column name.
        - date (str): The 'date' column name.
        - msisdn_bis (str): The 'msisdn_bis' column name.
        - date_bis (str): The 'date_bis' column name.
        - msisdn_change (str): The 'msisdn_change' column name.
        - date_change (str): The 'date_change' column name.
        - is_day_sc_change (str): The 'is_day_sc_change' column name.
        - change_index (str): The 'change_index' column name.
        - plan_code_before_change (str): The 'plan_code_before_change' column name.
        - plan_name_before_change (str): The 'plan_name_before_change' column name.
        - origin_code (str): The 'origin_code' column name.
        - origin_name (str): The 'origin_name' column name.
        - plan_code_after_change (str): The 'plan_code_after_change' column name.
        - new_code (str): The 'new_code' column name.
        - plan_name_after_change (str): The 'plan_name_after_change' column name.
        - new_name (str): The 'new_name' column name.
        - plan_code (str): The 'plan_code' column name.
        - code_plan (str): The 'code_plan' column name.
        - plan_name (str): The 'plan_name' column name.
        - plan_tarifaire (str): The 'plan_tarifaire' column name.
        - count_sc_change (str): The 'COUNT_SC_CHANGE' column name.
        - count_upgrade_voice (str): The 'COUNT_UPGRADE_VOICE' column name.
        - count_dowgrade_voice (str): The 'COUNT_DOWNGRADE_VOICE' column name.
        - count_stable_voice (str): The 'COUNT_STABLE_VOICE' column name.
        - count_upgrade_data (str): The 'COUNT_UPGRADE_DATA' column name.
        - count_downgrade_data (str): The 'COUNT_DOWNGRADE_DATA' column name.
        - count_stable_data (str): The 'COUNT_STABLE_DATA' column name.
        - count_upgrade_price (str): The 'COUNT_UPGRADE_PRICE' column name.
        - count_downgrade_price (str): The 'COUNT_DOWNGRADE_PRICE' column name.
        - count_stable_price (str): The 'COUNT_STABLE_PRICE' column name.
        - voice_hours (str): The 'voice_hours' column name.
        - data_gb (str): The 'data_gb' column name.
        - amount_ttc (str): The 'amount_ttc' column name.
        - temp_id_sc_change (str): The 'temp_id_sc_change' column name.
        - recency_latest_sc_change_3m (str): The 'RECENCY_LATEST_SC_CHANGE_3M' column name.
        - delta_voice_latest_sc_change_3m (str): The 'DELTA_VOICE_LATEST_SC_CHANGE_3M' column name.
        - temp_delta_voice (str): The 'temp_DELTA_VOICE' column name.
        - delta_data_latest_sc_change_3m (str): The 'DELTA_DATA_LATEST_SC_CHANGE_3M' column name.
        - temp_delta_data (str): The 'temp_DELTA_DATA' column name.
        - delta_price_latest_sc_change_3m (str): The 'DELTA_PRICE_LATEST_SC_CHANGE_3M' column name.
        - temp_delta_price (str): The 'temp_DELTA_PRICE' column name.
        - delta_voice (str): The 'DELTA_VOICE' column name.
        - delta_data (str): The 'DELTA_DATA' column name.
        - delta_price (str): The 'DELTA_PRICE' column name.
        - drop_columns (list): List of columns to be dropped.

    Methods:
        - get_start_date(self): Get the start date from the 'ScChange' class.
    """
    name = 'sc_merge'
    msisdn = "msisdn"
    date = "date"
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    msisdn_change = "msisdn_change"
    date_change = "date_change"
    is_day_sc_change = "is_day_sc_change"
    change_index = "change_index"
    plan_code_before_change = "plan_code_before_change"
    plan_name_before_change = "plan_name_before_change"
    origin_code = "origin_code"
    origin_name = "origin_name"
    plan_code_after_change = "plan_code_after_change"
    new_code = "new_code"
    plan_name_after_change = "plan_name_after_change"
    new_name = "new_name"
    plan_code = "plan_code"
    code_plan = 'code_plan'
    plan_name = "plan_name"
    plan_tarifaire = 'plan_tarifaire'
    count_sc_change = 'COUNT_SC_CHANGE'
    count_upgrade_voice = "COUNT_UPGRADE_VOICE"
    new_voice_hours = "new_voice_hours"
    origin_voice_hours = 'origin_voice_hours'
    new_data_gb = 'new_data_gb'
    origin_data_gb = "origin_data_gb"
    new_amount_ttc = "new_amount_ttc"
    origin_amount_ttc = "origin_amount_ttc"
    count_dowgrade_voice = "COUNT_DOWNGRADE_VOICE"
    count_stable_voice = "COUNT_STABLE_VOICE"
    count_upgrade_data = "COUNT_UPGRADE_DATA"
    count_downgrade_data = "COUNT_DOWNGRADE_DATA"
    count_stable_data = "COUNT_STABLE_DATA"
    count_upgrade_price = "COUNT_UPGRADE_PRICE"
    count_downgrade_price = "COUNT_DOWNGRADE_PRICE"
    count_stable_price = "COUNT_STABLE_PRICE"
    voice_hours = "voice_hours"
    data_gb = "data_gb"
    amount_ttc = "amount_ttc"
    temp_id_sc_change = "id_sc_change"
    recency_latest_sc_change_3m = "RECENCY_LATEST_SC_CHANGE_3M"
    delta_voice_latest_sc_change_3m = "DELTA_VOICE_LATEST_SC_CHANGE_3M"
    temp_delta_voice = "temp_DELTA_VOICE"
    delta_data_latest_sc_change_3m = "DELTA_DATA_LATEST_SC_CHANGE_3M"
    temp_delta_data = "temp_DELTA_DATA"
    delta_price_latest_sc_change_3m = "DELTA_PRICE_LATEST_SC_CHANGE_3M"
    temp_delta_price = "temp_DELTA_PRICE"
    delta_voice = "DELTA_VOICE"
    delta_data = "DELTA_DATA"
    delta_price = "DELTA_PRICE"

    drop_columns = ['COUNT_UPGRADE_VOICE', 'COUNT_DOWNGRADE_VOICE', 'COUNT_STABLE_VOICE', 'COUNT_UPGRADE_DATA',
                    'COUNT_DOWNGRADE_DATA', 'COUNT_STABLE_DATA',
                    'COUNT_UPGRADE_PRICE', 'COUNT_DOWNGRADE_PRICE', 'COUNT_STABLE_PRICE', 'DELTA_VOICE', 'DELTA_DATA',
                    'DELTA_PRICE',
                    'COUNT_SC_CHANGE', 'data_gb', 'amount_ttc', 'is_day_sc_change', 'code_plan', 'plan_tarifaire',
                    'cust_id', 'origin_code',
                    'origin_name', 'new_code', 'new_name', 'change_index', 'plan_code_before_change',
                    'plan_name_before_change', 'plan_code_after_change', 'plan_name_after_change',
                    'origin_plan_code', 'origin_voice_hours', 'origin_data_gb', 'origin_amount_ttc',
                    'new_plan_code', 'new_voice_hours', 'new_data_gb', 'new_amount_ttc']

    def __init__(self):
        super().__init__()

    def get_start_date(self):
        return ScChange().get_start_date()

    # def save_parquet(self, df, stage, saving_mode='append'):
    #     min_date = datetime.date(2023,3,1)

    #     return super().save_parquet(df, stage, saving_mode, min_date=min_date)
