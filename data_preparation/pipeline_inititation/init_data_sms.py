#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine


#%%
class FeatureDataSmsInit:
    """
    Class for initiating the feature extraction process for Data and Sms .

    This class performs the initiation steps for feature extraction related to  Data and Sms.

    Attributes:
    None

    Methods:
    - main: Initiates the feature extraction process for  Data and Sms.
    """

    def main(self):
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        print('Traffic data creation')
        df_traffic_data = RWPipeLine(TrafficData(), stages=[TrafficDataPreprocessing(),
                                                            TrafficDataFeatureExtraction()
                                                            ],
                                     #  read=[True]
                                     read=[True, False]
                                     , init_pip=True
                                     ).execute()
        print('Sms creation')
        # df_traffic_data = TrafficData().load_history(stage='feature_engineering',year=2023)
        df_traffic_sms = RWPipeLine(TrafficSms(), stages=[TrafficSmsPreprocessing()
            , TrafficSmsFeatureExtraction()
                                                          ],
                                    # read=[True]
                                    read=[True, False]
                                    , init_pip=True
                                    ).execute()
        print('----passed----')

    #%%


if __name__ == '__main__':
    feature_store = FeatureDataSmsInit()
    feature_store.main()
