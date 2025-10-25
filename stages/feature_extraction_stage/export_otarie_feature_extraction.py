from common.utils import *
from stages.feature_extraction_stage.main_feature_extraction import FeatureExtraction
from entities.export_otarie import ExportOtarie

class ExportOtarieFeatureExtraction(FeatureExtraction):

    def __init__(self, entity=ExportOtarie()):
        super().__init__(entity=entity)

        
            
    def execute(self, df=None):
        cols = [self.entity.k13,self.entity.k14_2g ,self.entity.k14_3g  ,self.entity.k14_4g , self.entity.k15_2g ,self.entity.k15_3g  ,self.entity.k15_4g , self.entity.k16_2g ,self.entity.k16_3g  ,self.entity.k16_4g ,
                self.entity.k17_2g ,self.entity.k17_3g  ,self.entity.k17_4g , self.entity.k18_2g ,self.entity.k18_3g  ,self.entity.k18_4g , self.entity.k19_2g ,self.entity.k19_3g  ,self.entity.k19_4g , self.entity.k20_2g ,self.entity.k20_3g  ,self.entity.k20_4g  ]        
        for col in cols : 
            df = self.create_features_count(df=df, main_col=col, windows=self.windows)
            df = self.create_features_count(df=df, main_col=col, windows=self.minus_windows)
        df = self.drop_temp_cols(df)   
        return df
