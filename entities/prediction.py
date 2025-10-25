#%%
from data_preparation.data_source import DataSourceOma
import pandas as pd
import os

class Prediction(DataSourceOma):
    """
    Class representing the 'Prediction' data source.

    Attributes:
        - discrete_features (list): List of discrete features.
        - msisdn (str): The 'msisdn' column name.
        - churn_score (str): The 'churn_score' column name.
        - bill (str): The 'bill' column name.
        - group (str): The 'group' column name.
        - target (str): The 'Target' column name.
        - dict_size_list (dict): Dictionary containing size values for different dates.
        - model_index (int): Index of the model used for prediction.
        - billing_date (datetime.date): Billing date for the prediction.
        - list_size (int): Size value retrieved based on the billing date.

    Methods:
        - __init__(self, model_index=2, billing_date=None): Constructor method initializing the 'Prediction' class.
        - save_csv(self, df, stage, target_only=True): Saves the DataFrame as a CSV file.
        - save_parquet(self, df, stage, saving_mode='append', min_date=None): Saves the DataFrame as a parquet file.

    """
    discrete_features = ['status', 'plan_code', 'mode_paiement', 'acquisition_channel', 'WIFI_CAPABLE', 'DUAL_SIM',
                         'HIGHEST_CAPABILITY', 'GPS', 'CAMERA']
    msisdn = 'msisdn'
    date = 'date'
    churn_score = 'churn_score'
    bill = 'bill'
    group = 'group'
    target = 'Target'
    dict_size_list = {
        1: 26000,
        18: 4000
    }

    def __init__(self, model_index=2,
                 billing_date=None, type_offer=None):
        super().__init__()
        self.model_index = model_index
        self.billing_date = billing_date
        if billing_date:
            self.list_size = self.dict_size_list[self.billing_date.day]
        self.type_offer = type_offer

    def get_list_path(self, stage, target_only=True, merge_list=None):
        if target_only:
            suffix = 'to_target'
        else:
            suffix = 'all'

        if merge_list:
            suffix = 'merge'

        # if stage == 'merge_features':
        #     load_or_save_dict = self.stage_load_dict[stage]
        # elif stage == 'prediction':
        #     load_or_save_dict = self.stage_save_dict[stage]

        if self.type_offer:
            suffix += '_{}'.format(self.type_offer)
        # output_path = '{}/campaign-{}/{}-{}-{}/list_pseudonymized_{}.csv'.format(load_or_save_dict,self.model_index,self.billing_date.year,self.billing_date.month,self.billing_date.day,suffix)
        output_path = '{}/campaign-{}/{}-{}-{}/list_pseudonymized_{}.csv'.format(self.stage_save_dict[stage],
                                                                                 self.model_index,
                                                                                 self.billing_date.year,
                                                                                 self.billing_date.month,
                                                                                 self.billing_date.day, suffix)

        return output_path

    def load_csv(self, target_only=True):
        stage = 'prediction'
        input_path = self.get_list_path(stage, target_only)
        df = pd.read_csv(input_path)

        return df

    def save_csv(self, df, stage, target_only=True, merge_list=None):
        print(type(df))
        # if target_only:
        #     suffix =  'to_target'
        # else:
        #     suffix = 'all'

        # output_path = '{}/campaign-{}/{}-{}-{}/list_pseudonymized_{}.csv'.format(self.stage_save_dict[stage],self.model_index,self.billing_date.year,self.billing_date.month,self.billing_date.day,suffix)
        output_path = self.get_list_path(stage, target_only, merge_list)

        print("output_path")
        print(output_path)
        
        # if the directory does not exist, it will be created
        dirname = os.path.dirname(output_path)
        os.makedirs(dirname, exist_ok=True)

        df.to_csv(output_path)

        print("Model saved in ", output_path)

    # TODO TO BE RENAME SAVE EVERYWHERE
    def save_parquet(self, df, stage, saving_mode='append', min_date=None):
        """
        Saves the DataFrame as a parquet file.

        Args:
            df (DataFrame): The DataFrame to be saved.
            - stage (str): The stage where the parquet file will be saved.
            - saving_mode (str, optional): The saving mode for the DataFrame. Defaults to 'append'.
            - min_date (datetime.date, optional): Minimum date value for reference. Defaults to None.

        Returns:
            None
        """
        self.save_csv(df, stage)
