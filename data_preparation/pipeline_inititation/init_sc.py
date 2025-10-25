#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine


#%%

class FeatureScInit:
    """
    Class for initiating the feature extraction process for Sc .

    This class performs the initiation steps for feature extraction related to  Sc.

    Attributes:
    None

    Methods:
    - main: Initiates the feature extraction process for  Sc.
    """

    def main(self):
        Utils.create_spark_session("FEATURE_STORE_RUNNING")

        print('Sc creation')
        sc_dict = Utils.load_sc_dict()
        # df_sc_change = ScChange().load_history(stage='feature_extraction',year=2023)
        df_sc_change = RWPipeLine(ScChange(), stages=[ScChangePreprocessing()], read=[True]
                                  , init_pip=True
                                  , save=[False]
                                  ).execute()
        # df_sc_change.show(5)
        df_sc_complement = RWPipeLine(ScComplement(), stages=[ScComplementPreprocessing()],
                                      read=[True]
                                      , save=[False]
                                      #   ,init_pip=True
                                      ).execute()

        df_sc_merge = RWPipeLine(ScMerge(), stages=[ScMergePreprocessing(df_sc_complement, df_sc_change)
            , ScFeatureExtraction(sc_dict)
                                                    ],
                                 #  read=[False]
                                 read=[False, False]

                                 , init_pip=True
                                 ).execute()
        print('----passed----')

    #%%


if __name__ == '__main__':
    feature_store = FeatureScInit()
    feature_store.main()
