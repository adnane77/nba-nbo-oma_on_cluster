from common.utils import *
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.export_a import ExportA

class ExportAFeatureExtraction(FeatureExtraction):

    def __init__(self,entity=ExportA()):
        super().__init__(entity=entity)

    
        
    def execute(self, df=None):
        cols = [self.entity.k1,self.entity.k2 ,self.entity.k3,self.entity.k4 ,self.entity.k5 ,self.entity.k6 ,self.entity.k7 ,self.entity.k8 
                # ,self.entity.k9 
                ,self.entity.k10 ]
        for col in cols : 
            df = self.create_features_count(df=df, main_col=col, windows=self.windows)
            df = self.create_features_count(df=df, main_col=col, windows=self.minus_windows)
        
        df = self.drop_temp_cols(df)
                            
        return df
