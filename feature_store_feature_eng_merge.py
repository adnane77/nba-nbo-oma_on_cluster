from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
from entities.msisdn_base import MsisdnBase
from stages.feature_engineering_stage.postprocessing import PostProcessing
from data_preparation.feature_store import FeatureStore
import sys

from common.hardcoded import Environment
#%%
class FeatureStoreInit(FeatureStore):
    def __init__(self,date_extraction):
        """
        Initializes the FeatureStoreInit class.
        """

        self.date_load = date_extraction
        self.feature_store = []
        self.stage = 'merge_features'
        self.columns_to_drop = [MsisdnBase.msisdn, MsisdnBase.date, MsisdnBase.activ_date]

    # TODO remove year=self.date_load in following function if you need to merge init feature store for all history

    def merge_tables(self, msisdn_base, *tables):
        """
        Merge multiple tables with the MSISDN base DataFrame.

        Parameters:
           - msisdn_base (pyspark.sql.DataFrame): The MSISDN base DataFrame.
           - *tables (pyspark.sql.DataFrame): Variable-length list of tables to merge.

        Returns:
           - pyspark.sql.DataFrame: The merged DataFrame.
        """
        merged_df = msisdn_base
        for table in tables:
            for col in table.columns:
                if col in set(merged_df.columns) - set([MsisdnBase.msisdn, MsisdnBase.date]):
                    table = table.drop(col)
            condition = [merged_df[MsisdnBase.msisdn] == table[MsisdnBase.msisdn],
                         merged_df[MsisdnBase.date] == table[MsisdnBase.date]]
            merged_df = merged_df.join(table, on=condition, how='left')
            for col in self.columns_to_drop:
                if col in table.columns:
                    merged_df = merged_df.drop(table[col])
        for col in merged_df.columns:
            if 'temp' in col:
                merged_df = merged_df.drop(col)

        return merged_df
    def main(self):
        """
        The main function to execute feature engineering and initialize the feature store.

        Initializes Spark session, creates the msisdn_base DataFrame, performs feature engineering,
        and stores the result in the feature store.
        """
        Utils.create_spark_session("FEATURE_STORE_RUNNING")


        print('Base loading')

        stage = 'feature_engineering'
        #load_by_month(self, date_load, stage=None, entity_path=None):
        #df_msisdn_base = MsisdnBase().load_by_month(self.date_load, stage=stage)
        df_msisdn_base = MsisdnBase().load_by_month(self.date_load, stage=stage)
        df_msisdn_base.show(5)
        print('Complaints loading')
        # df_complaints = RWPipeLine(Complaints(),stages=[ComplaintsPreprocessing(),
        #                                                    ComplaintsFeatureExtraction()
        #                                                    ],
        #                            read=[True,False]
        #                             ,init_pip=True
        #                             ).execute()
        df_complaints = Complaints().load_by_month(self.date_load, stage=stage)
        df_complaints.show(5)
        # print('Refill loading')
        # df_refill = RWPipeLine(Refill(),stages=[RefillPreprocessing(), 
        #                                         RefillFeatureExtraction()
        #                                         ],
        #                     #    read=[True]
        #                        read=[True,False]
        #                        ,init_pip=True
        #                        ).execute()
        print("Refill")
        df_refill = Refill().load_by_month(self.date_load, stage=stage)
        df_refill.show(5)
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
        df_sc_merge = ScMerge().load_by_month(self.date_load, stage=stage)
        df_sc_merge.show(5)
        print('Traffic data loading')
        # df_traffic_data = RWPipeLine(TrafficData(),stages=[TrafficDataPreprocessing(),
        #                                      TrafficDataFeatureExtraction()
        #                                      ],
        #                             #  read=[True]
        #                              read=[True,False]
        #                              ,init_pip=True
        #                              ).execute()
        # print('Sms loading')
        df_traffic_data = TrafficData().load_by_month(self.date_load, stage=stage)
        df_traffic_data.show(5)
        # df_traffic_sms = RWPipeLine(TrafficSms(),stages=[TrafficSmsPreprocessing()
        #                                                  ,TrafficSmsFeatureExtraction()
        #                                                  ], 
        #                             # read=[True]
        #                             read=[True,False]                                   
        #                             ,init_pip=True
        #                             ).execute()
        # print('Voice in loading')
        print('Sms loading')
        df_traffic_sms = TrafficSms().load_by_month(self.date_load, stage=stage)
        df_traffic_sms.show(5)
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
        print('Voice in out loading')
        # df_voice_in_out = RWPipeLine(VoiceInOut(),stages=[VoiceInOutFeatureExtraction(voice_in = df_voice_in,voice_out = df_voice_out)]
        #                              , read=[False]
        #                             ,init_pip=True
        #                             ).execute()
        df_voice_in_out = VoiceInOut().load_by_month(self.date_load, stage=stage)
        df_voice_in_out.show(5)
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
        df_adm = Adm().load_by_month(self.date_load, stage=stage)
        df_adm.show(5)

        print("Cell")
        #df_cell = CellExtraction().load_by_month(self.date_load, stage=stage)
        df_cell = CellExtraction().load_history(stage=stage)
        df_cell.show(5)

        print('Merging all features')
        # print('max_date_base :',df_msisdn_base.agg({MsisdnBase.date:'max'}).collect()[0][0]) 
        feature_store = self.merge_tables(df_msisdn_base, df_refill, df_sc_merge, 
                                          df_traffic_data,
                                          df_traffic_sms, df_voice_in_out, df_complaints, 
                                          df_adm,
                                          df_cell
                                        )
        #feature_store.persist()
        #feature_store.show(5)
        print('Postprocessing')
        feature_store = RWPipeLine(FeatureStoreEntity(),stages=[PostProcessing(extra_cols=None)], read=[False]
                                   ).execute(feature_store)
        print('----passed----')                

    

if __name__ == '__main__':
    #date_load = sys.argv[1]
    date_load = Environment.extraction_end_date
    feature_store = FeatureStoreInit(date_load)
    feature_store.main()


