from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
from entities.msisdn_base import MsisdnBase
from stages.feature_engineering_stage.postprocessing import PostProcessing
from data_preparation.feature_store import FeatureStore
import sys
#%%
class FeatureStoreInit(FeatureStore):
    def __init__(self,year_to_merge):
        """
        Initializes the FeatureStoreInit class.
        """
        self.year_to_merge = year_to_merge
        super().__init__()
    # TODO remove year=self.year_to_merge in following function if you need to merge init feature store for all history
    def main(self):
        """
        The main function to execute feature engineering and initialize the feature store.

        Initializes Spark session, creates the msisdn_base DataFrame, performs feature engineering,
        and stores the result in the feature store.
        """
        Utils.create_spark_session("FEATURE_STORE_RUNNING")


        print('Base loading')

        stage = 'feature_engineering'
        df_msisdn_base = MsisdnBase().load_history(stage=stage,year=self.year_to_merge)

        print('Complaints loading')
        # df_complaints = RWPipeLine(Complaints(),stages=[ComplaintsPreprocessing(),
        #                                                    ComplaintsFeatureExtraction()
        #                                                    ],
        #                            read=[True,False]
        #                             ,init_pip=True
        #                             ).execute()
        df_complaints = Complaints().load_history(stage=stage,year=self.year_to_merge)
        # print('Refill loading')
        # df_refill = RWPipeLine(Refill(),stages=[RefillPreprocessing(), 
        #                                         RefillFeatureExtraction()
        #                                         ],
        #                     #    read=[True]
        #                        read=[True,False]
        #                        ,init_pip=True
        #                        ).execute()
        df_refill = Refill().load_history(stage=stage,year=self.year_to_merge)
        print('Sc loading')
        # sc_dict =  Utils.load_sc_dict()

        # df_sc_change = RWPipeLine(ScChange(),stages=[ScChangePreprocessing()],read=[True]
        #                             ,init_pip=True
        #                             ).execute()
        # df_sc_complement = RWPipeLine(ScComplement(),stages=[ScComplementPreprocessingInit()], 
        #                               read=[True]
        #                               ,init_pip=True
        #                               ).execute()
        
        # df_sc_merge = RWPipeLine(ScMerge(),stages=[ScMergePreprocessing(df_sc_complement, df_sc_change)
        #                                            ,ScFeatureExtraction(sc_dict)
        #                                         ], 
        #                         #  read=[False]
        #                          read=[False, False]
                                 
        #                         ,init_pip=True
        #                         ).execute()
        df_sc_merge = ScMerge().load_history(stage=stage,year=self.year_to_merge)
        print('Traffic data loading')
        # df_traffic_data = RWPipeLine(TrafficData(),stages=[TrafficDataPreprocessing(),
        #                                      TrafficDataFeatureExtraction()
        #                                      ],
        #                             #  read=[True]
        #                              read=[True,False]
        #                              ,init_pip=True
        #                              ).execute()
        # print('Sms loading')
        df_traffic_data = TrafficData().load_history(stage=stage,year=self.year_to_merge)
        # df_traffic_sms = RWPipeLine(TrafficSms(),stages=[TrafficSmsPreprocessing()
        #                                                  ,TrafficSmsFeatureExtraction()
        #                                                  ], 
        #                             # read=[True]
        #                             read=[True,False]                                   
        #                             ,init_pip=True
        #                             ).execute()
        # print('Voice in loading')
        df_traffic_sms = TrafficSms().load_history(stage=stage,year=self.year_to_merge)
        # df_voice_in = RWPipeLine(VoiceIn(),stages=[VoiceInPreprocessing()
        #                                            , VoiceInFeatureExtraction()
        #                                         ], 
        #                         #  read=[True]
        #                          read=[True,False]                                 
        #                          ,init_pip=True
        #                          ).execute()
        # print('Voice out loading')
        # df_voice_out = RWPipeLine(VoiceOut(),stages=[VoiceOutPreprocessing()
        #                                              ,VoiceOutFeatureExtraction()
        #                                              ], 
        #                         #   read=[True]
        #                           read=[True,False]                                  
        #                           ,init_pip=True
        #                           ).execute()
        # print('Voice in out loading')
        # df_voice_in_out = RWPipeLine(VoiceInOut(),stages=[VoiceInOutFeatureExtraction(voice_in = df_voice_in,voice_out = df_voice_out)]
        #                              , read=[False]
        #                             ,init_pip=True
        #                             ).execute()
        df_voice_in_out = VoiceInOut().load_history(stage=stage,year=self.year_to_merge)
        
        print('Adm loading')
        # df_tac = RWPipeLine(Tac(),stages=[TacPreprocessing()], 
        #             read=[True]
                    
        #             # , save=False
        #             ).execute()
        # # print('max_date_base :',df_msisdn_base.agg({MsisdnBase.date:'max'}).collect()[0][0])
        # df_adm = RWPipeLine(Adm(),stages=[AdmPreprocessing(df_tac=df_tac), 
        #                             AdmFeatureExtraction()],  
        #                     read=[True, False]
        #                     ,init_pip=True
        #                     ).execute()
        df_adm = Adm().load_history(stage=stage,year=self.year_to_merge)

        print('Merging all features')
        # print('max_date_base :',df_msisdn_base.agg({MsisdnBase.date:'max'}).collect()[0][0]) 
        feature_store = self.merge_tables(df_msisdn_base, df_refill, df_sc_merge, 
                                          df_traffic_data,
                                          df_traffic_sms, df_voice_in_out, df_complaints, 
                                          df_adm
                                        )
        print('Postprocessing')
        feature_store = RWPipeLine(FeatureStoreEntity(),stages=[PostProcessing(extra_cols=None)], read=[False]
                                   ,init_pip=True
                                   ).execute(feature_store)
        print('----passed----')                

    

if __name__ == '__main__':
    year_to_merge = sys.argv[1]
    feature_store = FeatureStoreInit(year_to_merge)
    feature_store.main()


