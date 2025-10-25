#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
#%%
class FeatureVoiceInit:
    """
    Class for initiating the feature extraction process for Voice .

    This class performs the initiation steps for feature extraction related to  Voice.

    Attributes:
    None

    Methods:
    - main: Initiates the feature extraction process for  Voice.
    """
    def main(self):
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        stage = 'feature_engineering'

        print('Voice in creation')
        # df_voice_in = VoiceIn().load_parquet(stage=stage,interval=100)
        df_voice_in = RWPipeLine(VoiceIn(),stages=[
            VoiceInPreprocessing(),
                                                   VoiceInFeatureExtraction()
                                                ], 
                                #  read=[True],
                                 read=[True,False]                                 
                                 ,init_pip=True
                                # save=[False]
                                 ).execute()
        print('Voice out creation')
        # df_voice_out = VoiceOut().load_parquet(stage=stage,interval=100)
        df_voice_out = RWPipeLine(VoiceOut(),stages=[
            VoiceOutPreprocessing(),
                                                     VoiceOutFeatureExtraction()
                                                     ], 
                                #   read=[True],
                                  read=[True,False]                                  
                                  ,init_pip=True
                                # save=[False]
                                  ).execute()
        print('Voice in out creation')
        # df_voice_in = VoiceIn().load_history(stage='feature_engineering')
        # df_voice_out = VoiceOut().load_history(stage='feature_engineering')
        df_voice_in_out = RWPipeLine(VoiceInOut(),stages=[VoiceInOutFeatureExtraction(voice_in = df_voice_in,voice_out = df_voice_out)]
                                     , read=[False]
                                    ,init_pip=True
                                    ).execute()
        print('----passed----')                

    

#%%
if __name__ == '__main__':
    feature_store = FeatureVoiceInit()
    feature_store.main()
