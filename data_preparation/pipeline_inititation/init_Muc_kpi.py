#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
from common.hardcoded import Environment


#%%
class FeatureMUCKpiInit:
    """
    Class for initiating the feature extraction process for Most Used Cell Key Performance Indicators (KPIs).

    This class performs the initiation steps for feature extraction related to Most Used Cell KPIs.

    Attributes:
    None

    Methods:
    - main: Initiates the feature extraction process for Most Used Cell KPIs.
    """

    def main(self):
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        # define initiation max and min date 
        min_date = Environment.min_date
        max_date = Environment.max_date
        print('Export Most used cell creation')

        # df_cell_dic = CellDictExtraction().load_history_raw_data()

        agent_preproc_cell = CellExtractionPreprocessing(min_date_init=min_date, max_date_init=max_date
                                                         #    ,cell_dict=df_cell_dic
                                                         )

        df_cell = RWPipeLine(CellExtraction(), stages=[agent_preproc_cell
            , CellExtractionFeatureExtraction(agent_preproc=agent_preproc_cell)
                                                       ],
                             read=[True
                                 , False
                                   ]
                             , init_pip=True,
                             # save=[False,False]
                             ).execute()
        # df_cell.show(10)
        print('Export Most used cell creation DONE')


#%%
if __name__ == '__main__':
    feature_store = FeatureMUCKpiInit()
    feature_store.main()
