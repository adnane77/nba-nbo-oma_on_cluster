#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
from entities.msisdn_base import MsisdnBase
from stages.feature_engineering_stage.postprocessing import PostProcessing
import datetime


#%%

# TODO inherite of feature_store init
class FeatureStore:
    """
    A class representing the feature store for the churn campaign.

    The feature store merges various tables and generates features for the churn campaign.

    Attributes:
       - feature_store (list): A list of features.
       - stage (str): The stage name for feature merging (default: 'merge_features').
       - columns_to_drop (list): The list of columns to drop from the merged DataFrame.
    """

    def __init__(self):
        """
            Initialize a FeatureStore instance.
        """
        self.feature_store = []
        self.stage = 'merge_features'
        self.columns_to_drop = [MsisdnBase.msisdn, MsisdnBase.date, MsisdnBase.activ_date]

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
        The main method for generating features and the feature store for the churn campaign.
        """
        Utils.create_spark_session("FEATURE_STORE_RUNNING")
        print("FEATURE_STORE_RUNNING_{}".format(MsisdnBase().end_date))
        print('Base creation')

        df_msisdn_base = RWPipeLine(entity=MsisdnBase(), stages=[
        #    BasePreprocessing(),
            MsisdnBaseFeatureExtraction()
        ],
#                                    read=[True, False]
        read=[True]
        ,init_pip=True
                                    ).execute()
        #df_msisdn_base.persist()
        # to use in case base was already produced 
        #df_msisdn_base = MsisdnBase().load_by_duration(stage='feature_engineering', duration=8)
        print('Complaints creation')
        df_complaints = RWPipeLine(Complaints(), stages=[
#            ComplaintsPreprocessing(),
            ComplaintsFeatureExtraction()
        ],
#                                   read=[True, True]
        read=[True]
        , init_pip=True
                                   ).execute()
        #df_complaints.persist()
        print('Refill creation')
        df_refill = RWPipeLine(Refill(), stages=[
#            RefillPreprocessing(),
            RefillFeatureExtraction()
        ],
#                               read=[True, True]
        read=[True]
        , init_pip=True
                               ).execute()

        #df_refill.persist()
        print('Adm creation')
#        df_tac = RWPipeLine(Tac(), stages=[TacPreprocessing()],
#                            read=[True]
#
#                            , save=[False]
#                            ).execute()

        #df_tac.persist()
        df_adm = RWPipeLine(Adm(), stages=[
#            AdmPreprocessing(df_tac=df_tac),
            AdmFeatureExtraction()],
#                            read=[True, True]
            read=[True]
            , init_pip=True
                            ).execute()
        #df_adm.persist()
        print('Traffic data creation')
        df_traffic_data = RWPipeLine(TrafficData(), stages=[
#            TrafficDataPreprocessing(),
            TrafficDataFeatureExtraction()
        ],
#                                     read=[True, True]
        read=[True]
        , init_pip=True
                                     ).execute()
        #df_traffic_data.persist()
        print('Sms creation')
        df_traffic_sms = RWPipeLine(TrafficSms(), stages=[
#            TrafficSmsPreprocessing(),
             TrafficSmsFeatureExtraction()
        ],
#                                    read=[True, True]
        read=[True]
        , init_pip=True
                                    ).execute()
        #df_traffic_sms.persist()
        print('Voice in creation')
        df_voice_in = RWPipeLine(VoiceIn(), stages=[
#            VoiceInPreprocessing(),
            VoiceInFeatureExtraction()
        ],
#                                 read=[True, True]
        read=[True]
        , init_pip=True
                                 ).execute()
        #df_voice_in.persist()
        print('Voice out creation')
        df_voice_out = RWPipeLine(VoiceOut(), stages=[
#            VoiceOutPreprocessing(),
            VoiceOutFeatureExtraction()
        ],
#                                  read=[True, True]
        read=[True]
        , init_pip=True
                                  ).execute()

        #df_voice_out.persist()
        print('Sc creation')
        sc_dict = Utils.load_sc_dict()

#        df_sc_change = RWPipeLine(ScChange(), stages=[ScChangePreprocessing()], read=[True], save=[False]
#                                  ).execute()
        #df_sc_change.persist()
#        df_sc_complement = RWPipeLine(ScComplement(), stages=[ScComplementPreprocessing()],
#                                      read=[True], save=[False]
#                                      ).execute()

        #df_sc_complement.persist()
        df_sc_merge = RWPipeLine(ScMerge(), stages=[
#            ScMergePreprocessing(df_sc_complement, df_sc_change),
            ScFeatureExtraction(sc_dict)],
            read=[True]
            , init_pip=True
#                                 read=[False, True]
                                 ).execute()

        #df_sc_merge.persist()
        print('Voice in out creation')
        df_voice_in_out = RWPipeLine(VoiceInOut(),
                                     stages=[VoiceInOutFeatureExtraction(voice_in=df_voice_in, voice_out=df_voice_out)]
                                     , read=[False]
                                     , init_pip=True
                                     ).execute()
        #df_voice_in_out.persist()
        print('Most Used cell creation creation')

        
        df_cell = RWPipeLine(CellExtraction(), stages=[
#            CellExtractionPreprocessing(),
            CellExtractionFeatureExtraction()],
                              read=[True]
                              , init_pip=True
#                             read=[True, True]
                             ).execute()

        #df_cell.persist()
        print('Merging all features')
#        feature_store = self.merge_tables(df_msisdn_base, df_refill, df_sc_merge,
#                                          df_traffic_data,
#                                          df_traffic_sms, df_voice_in_out, df_complaints,
#                                          df_adm, df_cell)

        #feature_store.persist()
        #feature_store.show()
        print('Postprocessing')
#        feature_store = RWPipeLine(FeatureStoreEntity(), stages=[PostProcessing(extra_cols=None)],
#                                   read=[False]).execute(feature_store)
        print('----passed----')




#%%
if __name__ == '__main__':
    feature_store = FeatureStore()
    feature_store.main()
    print('Saving feature store')

# %%
