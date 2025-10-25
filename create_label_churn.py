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
from pyspark.sql.functions import substring
from pyspark.sql.functions import col, when
#%%
# TODO be carefull this script is not automated, path has to be check on harcoded for merge features, to check if all merge features are in the godd path if not load table by table, add new table to merge features if necessary too
class CreateLabelChurn(FeatureStore):

    def __init__(self):
        self.columns_to_drop = [MsisdnBase.msisdn, MsisdnBase.date]
    
    def merge_tables(self, msisdn_base, *tables):
        merged_df = msisdn_base
        print("Before merged_df :")
        merged_df.persist()
        merged_df.show()
        #df_msisdn_base.unpersist()
        #print("year :")
        #df_year = merged_df.select(substring(F.col("date"), 0, 4).cast("int").alias("annee")).distinct()
        #df_year.show()
        #i=0

        for table in tables:
            for col in table.columns:
                if col in set(merged_df.columns) - set([MsisdnBase.msisdn, MsisdnBase.date]):
                    table = table.drop(col)
            condition = [merged_df[MsisdnBase.msisdn] == table[MsisdnBase.msisdn],
                           merged_df[MsisdnBase.date] == table[MsisdnBase.date]]
            #i=i+1
            #print("TableName : table_{}".format(i) )
            #print("Merge conditions")
            #print("MsisdnBase.msisdn : ", MsisdnBase.msisdn)
            #print("MsisdnBase.date ", MsisdnBase.date)
            #table.persist()
            #table.show()
            #table.unpersist()
            #print("Number of rows ", table.count())
            merged_df = merged_df.join(table, on=condition, how='inner')
            for col in self.columns_to_drop:
                if col in table.columns:
                    merged_df = merged_df.drop(table[col])
            #print("merged_df :")
            #merged_df.persist()
            #merged_df.show()
        for col in merged_df.columns:
            if 'temp' in col:
                merged_df = merged_df.drop(col)

        return merged_df

    def main(self):
        """_Create nex training set, if there is a common merge feature path to be used to create new training set, else load all table that need to be merge either with load_by_duration function or load_hitory if there is enought depths in all tables used _
        """
        Utils.create_spark_session("LABEL_CREATION_RUNNING")

        # load raw data last base extracted
        #df_msisdn_base_raw = MsisdnBase().load_history(entity_path='/user/op_user1/churn/data/nba-nbo-preprocessing/msisdn_base')
        df_msisdn_base_raw = MsisdnBase().load_history_raw_data()
        print("showing df_msisdn_base_raw")
        df_msisdn_base_raw.persist()
        df_msisdn_base_raw.show(10)
        df_msisdn_base_raw.unpersist()
        print('df_msisdn_base_raw show')
        # TODO to test with feature_extraction stage instead should be faster
        stage = 'feature_engineering' 
        #stage = 'feature_extraction'
        df_msisdn_base = MsisdnBase().load_history(stage=stage)
        #df_msisdn_base = MsisdnBase().load_history(stage=stage)
        #df_msisdn_base = MsisdnBase().load_history(entity_path='/user/op_user1/churn/data/nba-nbo-preprocessing/msisdn_base/')
        print("showing df_msisdn_base")
        #df_msisdn_base.persist()
        #df_msisdn_base.show()
        print('df_msisdn_base show')
        #df_msisdn_base.unpersist()
        

        label_df = RWPipeLine(Offer(type_offer='all',step=True),stages=[Label(df_msisdn_base_raw)], 
                              read=[False],
                              save=[False]
                              ).execute(df_msisdn_base)
                            

        #print("year label_df :")
        #df_year = label_df.select(F.col("date")).filter(substring(F.col("date"), 0, 4).cast("int") == "2024").distinct()
        #df_year.show(300)
        print("showing label_df")
        label_df.persist()
        label_df.count()
        sorted_df = label_df.orderBy(col('date').desc())
        # Show the sorted DataFrame
        sorted_df.show(100)
        print("counting label_df")
        label_df.unpersist()
        
        # TODO use load by duration here load_history is use directly since there is not enought date saved in merge features
        start_date = Environment.min_date
        #rows = [list(row) for row in label_df.agg(max(F.col("date"))).collect()]
        #print("end_date ")
        #print(rows)
        #end_date =label_df.agg({MsisdnBase.date:'max'}).collect()[0][0]
        end_date = Environment.max_date
        print("Start Date :", start_date)
        print("End Date :", end_date)

        #exit(0)
        # TODO if this script is used to check if there is enought date for a specific training set uncomment condition and specify date
        if end_date > datetime.date(2023,5,22):
            #print(end_date)
            delta = end_date - start_date
            print("Delta : ", delta)
            stage_fe = 'feature_engineering'
            #stage_fe = 'feature_extraction'

            #feature_store = FeatureStoreEntity().load_by_duration(duration=delta.days,end_date=end_date)

            #df_complaints = Complaints().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_complaints = Complaints().load_history(stage=stage_fe)
            print("df_complaints")
            df_complaints.persist()
            df_complaints.show()
            print("counting df_complaints")
            df_complaints.unpersist()
            #df_refill = Refill().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_refill = Refill().load_history(stage=stage_fe)
            print("df_refill")
            df_refill.persist()
            df_refill.show()
            print("counting df_refill")
            df_refill.unpersist()
            #df_adm = Adm().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_adm = Adm().load_history(stage=stage_fe)
            print("df_adm")
            df_adm.persist()
            df_adm.show()
            print("counting df_adm")
            df_adm.unpersist()

            #df_traffic_data = TrafficData().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_traffic_data = TrafficData().load_history(stage=stage_fe)
            print("df_traffic_data")
            df_traffic_data.persist()
            df_traffic_data.show()
            print("counting df_traffic_data")
            df_traffic_data.unpersist()

            #df_traffic_sms = TrafficSms().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_traffic_sms = TrafficSms().load_history(stage=stage_fe)
            print("df_traffic_sms")
            df_traffic_sms.persist()
            df_traffic_sms.show()
            print("counting df_traffic_sms")
            df_traffic_sms.unpersist()
            #df_sc_merge = ScMerge().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_sc_merge = ScMerge().load_history(stage=stage_fe)
            print("df_sc_merge")
            df_sc_merge.persist()
            df_sc_merge.show()
            print("counting df_sc_merge")
            df_sc_merge.unpersist()
            #df_voice_in_out = VoiceInOut().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_voice_in_out = VoiceInOut().load_history(stage=stage_fe)
            print("df_voice_in_out")
            df_voice_in_out.persist()
            df_voice_in_out.show()
            print("counting df_voice_in_out")
            df_voice_in_out.unpersist()
           
            #df_cell = CellExtraction().load_by_duration(stage=stage_fe,duration=delta.days,end_date=end_date)
            df_cell = CellExtraction().load_history(stage=stage_fe)
            print("df_cell")
            df_cell.persist()
            df_cell.show()
            print('counting df_cell')
            df_cell.unpersist()





            feature_store = FeatureStoreEntity().load_history()
            print("dataframe feature_store")
            feature_store.persist()
            feature_store.show()
            print("counting feature_store")
            feature_store.unpersist()
        
            # # TODO add any table not already merge with feature_store

            # # as example export_gb = ExportGB().load_history()
            
            feature_store = self.merge_tables(
            label_df, 
            feature_store,
            df_cell,
            df_refill,
            df_adm,
            df_traffic_data,
            df_traffic_sms,
            df_sc_merge,
            df_voice_in_out,
            df_complaints
            # ,export_gb
            )
            print("data feature_store merged")
            feature_store.persist()
            #feature_store.show()

            print('Postprocessing')
            feature_store = RWPipeLine(Offer(type_offer='all'), stages=[PostProcessing(extra_cols=None)],
                                        read=[False]).execute(feature_store)
            
        else:
            print('not enought deph')



if __name__ == '__main__':
    create_label = CreateLabelChurn()
    print('Saving feature store with label')
    create_label.main()

