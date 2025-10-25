#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine


#%%
class FeatureRefillAdmInit:
    """
    Class for initiating the feature extraction process for Refill .

    This class performs the initiation steps for feature extraction related to  Refill.

    Attributes:
    None

    Methods:
    - main: Initiates the feature extraction process for  Refill.
    """

    def main(self):
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        print('Refill creation')
        df_refill = RWPipeLine(Refill(), stages=[RefillPreprocessing(),
                                                 RefillFeatureExtraction()
                                                 ],
                               #    read=[True]
                               read=[True, False]
                               , init_pip=True
                               ).execute()
        print('Adm creation')
        df_tac = RWPipeLine(Tac(), stages=[TacPreprocessing()],
                            read=[True]

                            , save=False
                            ).execute()
        # print('max_date_base :',df_msisdn_base.agg({MsisdnBase.date:'max'}).collect()[0][0])
        df_adm = RWPipeLine(Adm(), stages=[AdmPreprocessing(df_tac=df_tac),
                                           AdmFeatureExtraction()],
                            read=[True, False]
                            , init_pip=True
                            ).execute()
        print('----passed----')
    #%%


if __name__ == '__main__':
    feature_store = FeatureRefillAdmInit()
    feature_store.main()
    # fs = feature_store.main()

# %%
