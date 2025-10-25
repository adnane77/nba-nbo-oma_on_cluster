#%%
from common.utils import Utils
from data_preparation.needed_imports import *
from pipelines.write_load_pipeline import RWPipeLine
from entities.msisdn_base import MsisdnBase
from stages.feature_engineering_stage.postprocessing import PostProcessing
import pyspark.sql.functions as F
from data_preparation.feature_store import FeatureStore
import datetime
from common.hardcoded import Environment
#%%
# TODO be carefull this script is not automated, path has to be check on harcoded for merge features, to check if all merge features are in the godd path if not load table by table, add new table to merge features if necessary too
class CreateLabelChurn(FeatureStore):

    def __init__(self):
        self.columns_to_drop = [MsisdnBase.msisdn, MsisdnBase.date]
    
    def merge_tables(self, msisdn_base, *tables):
        merged_df = msisdn_base
        for table in tables:
            for col in table.columns:
                if col in set(merged_df.columns) - set([MsisdnBase.msisdn, MsisdnBase.date]):
                    table = table.drop(col)
            condition = [merged_df[MsisdnBase.msisdn] == table[MsisdnBase.msisdn],
                         merged_df[MsisdnBase.date] == table[MsisdnBase.date]]
            merged_df = merged_df.join(table, on=condition, how='inner')
            for col in self.columns_to_drop:
                if col in table.columns:
                    merged_df = merged_df.drop(table[col])
        for col in merged_df.columns:
            if 'temp' in col:
                merged_df = merged_df.drop(col)

        return merged_df

    def main(self):
        """_Create nex training set, if there is a common merge feature path to be used to create new training set, else load all table that need to be merge either with load_by_duration function or load_hitory if there is enought depths in all tables used _
        """
        Utils.create_spark_session("LABEL_CREATION_RUNNING")

        # load raw data last base extracted
        df_msisdn_base_raw = MsisdnBase().load_history_raw_data()
        # TODO to test with feature_extraction stage instead should be faster
        stage = 'feature_engineering' 
        #stage = 'feature_extraction'
        df_msisdn_base = MsisdnBase().load_history(stage=stage)
  
        label_df = RWPipeLine(Offer(type_offer='all',step=True),stages=[Label(df_msisdn_base_raw)], 
                              read=[False],
                              save=[False]
                              ).execute(df_msisdn_base)
        
         # TODO use load by duration here load_history is use directly since there is not enought date saved in merge features
        
        start_date = Environment.min_date
        end_date =label_df.agg({MsisdnBase.date:'max'}).collect()[0][0]
        #end_date = Environment.max_date
        
        # TODO if this script is used to check if there is enought date for a specific training set uncomment condition and specify date
        if end_date > datetime.date(2023,8,22):
            print(end_date)
            delta = end_date - start_date
            stage_fe = 'feature_engineering'

            #feature_store = FeatureStoreEntity().load_by_duration(duration=delta.days,end_date=end_date)

            df_complaints = Complaints().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_refill = Refill().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_adm = Adm().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_traffic_data = TrafficData().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_traffic_sms = TrafficSms().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_sc_merge = ScMerge().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_voice_in_out = VoiceInOut().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_cell = CellExtraction().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)






            #feature_store = FeatureStoreEntity().load_history()
        
            # # TODO add any table not already merge with feature_store

            # # as example export_gb = ExportGB().load_history()
            #df_cell = CellExtraction().load_history(stage=stage_fe)


            

            feature_store = self.merge_tables(label_df
            #,feature_store
            ,df_cell,df_complaints,df_refill,df_adm,df_traffic_data,df_traffic_sms,df_sc_merge,df_voice_in_out
                                            # ,export_gb
                                            )

            print('Postprocessing')
            feature_store = RWPipeLine(Offer(type_offer='all'), stages=[PostProcessing(extra_cols=None)],
                                        read=[False]).execute(feature_store)
            
        else:
            print('not enought deph')


#%%
if __name__ == '__main__':
    create_label = CreateLabelChurn()
    print('Saving feature store with label')
    create_label.main()


# %%
