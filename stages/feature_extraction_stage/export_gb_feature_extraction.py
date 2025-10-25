from common.utils import *
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.export_gb import ExportGB

class ExportGBFeatureExtraction(FeatureExtraction):

    def __init__(self,entity=ExportGB()):
        super().__init__(entity=entity)

        
            
    def execute(self, df=None):
        cols = [self.entity.k9,self.entity.k12]
        for col in cols : 
            df = self.create_features_count(df=df, main_col=col, windows=self.windows)
            df = self.create_features_count(df=df, main_col=col, windows=self.minus_windows)
        df = self.drop_temp_cols(df)  
        return df
