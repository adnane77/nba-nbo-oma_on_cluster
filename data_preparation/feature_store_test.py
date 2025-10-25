#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
from entities.msisdn_base import MsisdnBase
from stages.feature_engineering_stage.postprocessing import PostProcessing
from common.utils import Environment
from entities.model import Model
import datetime
import pandas as pd
from pyspark.sql import functions as F


#%%

# TODO inherite of feature_store init
class FeatureStore:

    def __init__(self):
        self.feature_store = []
        self.stage = 'merge_features'
        self.columns_to_drop = [MsisdnBase.msisdn, MsisdnBase.date, MsisdnBase.activ_date]

    def merge_tables(self, msisdn_base, *tables):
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
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        print("FEATURE_STORE_RUNNING_{}".format(MsisdnBase().end_date))
        print('Base creation')
        stage = 'feature_engineering'
        # df_msisdn_base = RWPipeLine(entity=MsisdnBase(),stages=[
        #     BasePreprocessing(),
        #     MsisdnBaseFeatureExtraction()
        #                                                         ],
        #                             read=[True,False]
        #                             ).execute()
        # to use in case base was already produced 
        df_msisdn_base = MsisdnBase().load_by_duration(stage=stage, duration=8)
        print('Complaints creation')
        df_complaints = Complaints().load_by_duration(stage=stage, duration=8)
        # df_complaints = RWPipeLine(Complaints(),stages=[
        #     ComplaintsPreprocessing(),
        #                                                    ComplaintsFeatureExtraction()
        #                                                    ],
        #                            read=[True,True]
        #                             ).execute()
        print('Refill creation')
        df_refill = Refill().load_by_duration(stage=stage, duration=8)
        # df_refill = RWPipeLine(Refill(),stages=[
        #     RefillPreprocessing(), 
        #                                         RefillFeatureExtraction()
        #                                         ],
        #                        read=[True,True]
        #                        ).execute()

        print('Adm creation')
        # df_tac = RWPipeLine(Tac(),stages=[TacPreprocessing()], 
        #             read=[True]

        #             , save=[False]
        #             ).execute()
        df_adm = Adm().load_by_duration(stage=stage, duration=8)
        # df_adm = RWPipeLine(Adm(),stages=[
        #     AdmPreprocessing(df_tac=df_tac), 
        #                             AdmFeatureExtraction()],  
        #                     read=[True,True]
        #                     ).execute()
        print('Traffic data creation')
        df_traffic_data = TrafficData().load_by_duration(stage=stage, duration=8)
        # df_traffic_data = RWPipeLine(TrafficData(),stages=[
        #                                     TrafficDataPreprocessing(),
        #                                     TrafficDataFeatureExtraction()
        #                                      ],
        #                              read=[True,True]
        #                              ).execute()
        print('Sms creation')
        df_traffic_sms = TrafficSms().load_by_duration(stage=stage, duration=8)
        # df_traffic_sms = RWPipeLine(TrafficSms(),stages=[
        #                                                 TrafficSmsPreprocessing()
        #                                                  ,TrafficSmsFeatureExtraction()
        #                                                  ], 
        #                             read=[True,True]                                   
        #                             ).execute()
        # print('Voice in creation')
        # df_voice_in = VoiceIn().load_by_duration(stage=stage,duration=8)
        # df_voice_in = RWPipeLine(VoiceIn(),stages=[
        #                                             VoiceInPreprocessing(),
        #                                             VoiceInFeatureExtraction()
        #                                         ], 
        #                          read=[True,True]                             
        #                          ).execute()
        # print('Voice out creation')
        # df_voice_out = VoiceOut().load_by_duration(stage=stage,duration=8)
        # df_voice_out = RWPipeLine(VoiceOut(),stages=[
        #                                             VoiceOutPreprocessing(),
        #                                              VoiceOutFeatureExtraction()
        #                                              ], 
        #                           read=[True,True]                                  
        #                           ).execute()

        print('Sc creation')
        # sc_dict =  Utils.load_sc_dict()

        # df_sc_change = RWPipeLine(ScChange(),stages=[ScChangePreprocessing()],read=[True],save=[False]
        #                             ).execute()
        # df_sc_complement = RWPipeLine(ScComplement(),stages=[ScComplementPreprocessing()], 
        #                               read=[True],save=[False]
        #                               ).execute()
        df_sc_merge = ScMerge().load_by_duration(stage=stage, duration=8)
        # df_sc_merge = RWPipeLine(ScMerge(),stages=[
        #     # ScMergePreprocessing(df_sc_complement, df_sc_change),
        #                                  ScFeatureExtraction(sc_dict)], 
        #                          read=[True]
        #                         #  read=[False, True]          
        #                          ).execute()

        print('Voice in out creation')
        df_voice_in_out = VoiceInOut().load_by_duration(stage=stage, duration=8)
        # df_voice_in_out = RWPipeLine(VoiceInOut(),stages=[VoiceInOutFeatureExtraction(voice_in = df_voice_in,voice_out = df_voice_out)]
        #                              , read=[False]
        #                             ).execute()
        print('Most Used cell creation creation')
        df_cell = CellExtraction().load_by_duration(stage=stage, duration=8)
        # df_cell_dict =  CellDictExtraction().load_raw_data()
        # df_cell = RWPipeLine(CellExtraction(),stages=[
        #     # CellExtractionPreprocessing(cell_dict=df_cell_dict),
        #                                            CellExtractionFeatureExtraction()],
        #                     # save=[False,True],
        #                     read=[True]
        #                     # read=[True,True] 
        #                     ).execute()
        print('Merging all features')
        feature_store = self.merge_tables(df_msisdn_base, df_refill, df_sc_merge,
                                          df_traffic_data,
                                          df_traffic_sms, df_voice_in_out, df_complaints,
                                          df_adm, df_cell)

        print('Postprocessing')
        feature_store = RWPipeLine(FeatureStoreEntity(), stages=[PostProcessing(extra_cols=None)],
                                   read=[False]).execute(feature_store)
        print('----passed----')

#%%
# if __name__ == '__main__':
#     feature_store = FeatureStore()
#     feature_store.main()
#     print('Saving feature store')
#%%
# import subprocess
# import sys
# # subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'tabulate==0.9.0'])
# subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'xgboost==1.6.2'])
# # from tabulate import tabulate
# import xgboost
# class FeatureImportance:
#     def main(self):
#         Utils.create_spark_session("FEATURE_STORE_RUNNING")
#         model_v2_2 = Model(model_index=Environment.index_all)
#         scores = model_v2_2.model.get_fscore()
#         sorted_scores = sorted(scores.items(), key=lambda x: x[1], reverse=True)
#         table_data = [(i+1, f, s) for i, (f, s) in enumerate(sorted_scores)]
#         feature_importance_df = pd.DataFrame(data=table_data, columns=['index', 'feature_names', 'feature_importance']).drop('index', axis=1)
#         feature_importance_df=feature_importance_df.iloc[:101]
#         feature_importance_df['feature_importance'] = feature_importance_df['feature_importance']/feature_importance_df['feature_importance'].sum()
#         feature_importance_df.to_csv('{}/feature_importance_v2_2.csv'.format(Environment.testing_path))

# #%%
# if __name__ == '__main__':
#     feature_imp = FeatureImportance()
#     feature_imp.main()
#%%
