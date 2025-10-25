#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
from entities.msisdn_base import MsisdnBase

#%%
class FeatureMsisdnBaseInit:
    """
    Class for initiating the feature extraction process for Msisdn Base.

    This class performs the initiation steps for feature extraction related to Msisdn Base.

    Attributes:
    None

    Methods:
    - main: Initiates the feature extraction process for Msisdn Base.
    """
    def main(self):
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        print('Base creation')
        # df_msisdn_base_raw = MsisdnBase().load_history_raw_data()
        df_msisdn_base = RWPipeLine(entity=MsisdnBase(),stages=[BasePreprocessing()
                                                                , MsisdnBaseFeatureExtraction()
                                                                ],
                                   read=[True,False]

                                    ).execute()

        print('----passed----')                

#%%
if __name__ == '__main__':
    feature_store = FeatureMsisdnBaseInit()
    feature_store.main()
