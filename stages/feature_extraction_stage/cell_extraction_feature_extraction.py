from common.utils import *
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.cell_extraction import CellExtraction
from stages.preprocessing_stage.cell_extraction_preprocessing import CellExtractionPreprocessing

class CellExtractionFeatureExtraction(FeatureExtraction):
    
    def __init__(self, entity=CellExtraction(),agent_preproc=CellExtractionPreprocessing()):
        super().__init__(entity=entity)
        self.agent_preproc = agent_preproc
    
    def count_loc_change(self,df,main_col,change_col):
        df = (df.withColumn(
                    main_col,
                     F.when(F.lag(change_col).over(Window().partitionBy(F.col(self.entity.msisdn)).orderBy(F.col(self.entity.date))) != df[change_col], 1).otherwise(0))
            )
        df = self.create_features_sum(main_col=main_col,df=df,windows=self.minus_windows)
        return df
        
    def create_most_used_cell(self, main_col, df, windows):
        # output_features = {}
        windows_spec = Window().partitionBy(F.col(self.entity.msisdn)).orderBy(F.col(self.entity.date))
        
        for wname, wdef in windows.items():
            period = int(wname.split('-')[-1])            # output_features[f'MOST_USED_{main_col}_{wname}'] = 
            df = df.withColumn(
                f'MOST_USED_{main_col}_{wname}',
                F.lag(main_col,period).over(windows_spec)
            )
        return df
    
    def fill_missing(self,df):
        cols_to_fill = list(df.columns)
        cols_to_fill.remove(self.entity.msisdn)
        cols_to_fill.remove(self.entity.date)
        df = self.agent_preproc.get_base_all_days(df)
        print("agent_preproc.get_base_all_days")
        df.show()
        df = self.agent_preproc.fill_nan_by_cols(df,cols_to_fill=cols_to_fill)
        
        return df
        
    
    def execute(self,df):
        print("Before extraction")
        df.show()
        df.count()
        df = self.count_loc_change(df,main_col=self.entity.count_cgi_change,change_col=self.entity.cgi)
        df = self.count_loc_change(df, main_col=self.entity.count_lac_change,change_col=self.entity.lac)
        df = self.count_loc_change(df,main_col=self.entity.count_sac_change,change_col=self.entity.sac)
        print("After count_loc_change")
        df.show()
        df.count()
        df = self.create_most_used_cell(main_col=self.entity.lac,df=df,windows=self.minus_windows)
        df = self.create_most_used_cell(main_col=self.entity.sac,df=df,windows=self.minus_windows)
        print("After create_most_used_cell")
        df.show()
        #df.count()
        df = self.drop_temp_cols(df)
        print("After drop_temp_cols")
        df.show()
        #df.count()
        df = self.fill_missing(df)
        # TODO remove print of df
        print("After self.fill_missing")
        #df.show(10)
        
        return df
