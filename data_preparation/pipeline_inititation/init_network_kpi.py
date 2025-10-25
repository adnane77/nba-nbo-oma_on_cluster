#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
from common.hardcoded import Environment


#%%
class FeatureNewtorkKpiInit:
    """
    Class for initiating the feature extraction process for Network KPIs .

    This class performs the initiation steps for feature extraction related to  Network KPIs.

    Attributes:
    None

    Methods:
    - main: Initiates the feature extraction process for  Network KPIs.
    """

    def main(self):
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        # define initiation max and min date 
        min_date = Environment.min_date
        max_date = Environment.max_date
        print('Export A creation')
        df_export_a = RWPipeLine(ExportA(), stages=[ExportAPreprocessing(min_date_init=min_date, max_date_init=max_date)
            , ExportAFeatureExtraction()
                                                    ],
                                 read=[True, False]
                                 , init_pip=True
                                 ).execute()
        print('Export GB creation')
        df_export_gb = RWPipeLine(ExportGB(),
                                  stages=[ExportGBPreprocessing(min_date_init=min_date, max_date_init=max_date)
                                      , ExportGBFeatureExtraction()
                                          ],
                                  read=[True, False]
                                  , init_pip=True
                                  ).execute()
        print('Export Otarie creation')
        df_export_otarie = RWPipeLine(ExportOtarie(),
                                      stages=[ExportOtariePreprocessing(min_date_init=min_date, max_date_init=max_date)
                                          , ExportOtarieFeatureExtraction()
                                              ],
                                      read=[True, False]
                                      , init_pip=True
                                      ).execute()

        print('----passed----')

    #%%


if __name__ == '__main__':
    feature_store = FeatureNewtorkKpiInit()
    feature_store.main()
