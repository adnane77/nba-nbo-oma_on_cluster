#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
#%%
class FeatureComplaintsInit:
    """
    Class for initiating the feature extraction process for Complaints .

    This class performs the initiation steps for feature extraction related to  Complaints.

    Attributes:
    None

    Methods:
    - main: Initiates the feature extraction process for  Complaints.
    """
    def main(self):
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        print('Complaints creation')
        df_complaints = RWPipeLine(Complaints(),stages=[ComplaintsPreprocessing(),
                                                           ComplaintsFeatureExtraction()
                                                           ],
                                   read=[True,False]
                                    ,init_pip=True
                                    ).execute()
        print('----passed----')                  

#%%
if __name__ == '__main__':
    feature_store = FeatureComplaintsInit()
    feature_store.main()
