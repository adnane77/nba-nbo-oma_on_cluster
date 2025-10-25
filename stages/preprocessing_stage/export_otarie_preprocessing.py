from common.utils import *
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.export_otarie import ExportOtarie

class ExportOtariePreprocessing(Preprocessing):

    def __init__(self,entity=ExportOtarie(),min_date_init=None,max_date_init=None):
        super().__init__(entity,min_date_init,max_date_init)
        # TODO keep here or in entity as self.entity.columns to fill ???
        self.cols_to_fill =  [self.entity.k13,self.entity.k14_2g ,self.entity.k14_3g  ,self.entity.k14_4g , self.entity.k15_2g ,self.entity.k15_3g  ,self.entity.k15_4g , self.entity.k16_2g ,self.entity.k16_3g  ,self.entity.k16_4g ,
                 self.entity.k17_2g ,self.entity.k17_3g  ,self.entity.k17_4g , self.entity.k18_2g ,self.entity.k18_3g  ,self.entity.k18_4g , self.entity.k19_2g ,self.entity.k19_3g  ,self.entity.k19_4g , self.entity.k20_2g ,self.entity.k20_3g  ,self.entity.k20_4g  ]
       

    def fill_nan_kpis(self,df):

        cols = [self.entity.k13,self.entity.k14_2g ,self.entity.k14_3g  ,self.entity.k14_4g , self.entity.k15_2g ,self.entity.k15_3g  ,self.entity.k15_4g , self.entity.k16_2g ,self.entity.k16_3g  ,self.entity.k16_4g ,
                 self.entity.k17_2g ,self.entity.k17_3g  ,self.entity.k17_4g , self.entity.k18_2g ,self.entity.k18_3g  ,self.entity.k18_4g , self.entity.k19_2g ,self.entity.k19_3g  ,self.entity.k19_4g , self.entity.k20_2g ,self.entity.k20_3g  ,self.entity.k20_4g  ]
       
        for  col  in  cols : 
            df = df.withColumn("first_"+col, F.first(F.col(col),ignorenulls=True).over(Window.partitionBy(self.entity.msisdn).orderBy(self.entity.date).rowsBetween(0, Window.unboundedFollowing)))
            df = df.withColumn(col, F.last(F.col(col), ignorenulls=True).over(Window.partitionBy(self.entity.msisdn).orderBy(self.entity.date)))
            df = df.withColumn(col,F.when(F.col(col).isNull(), F.col("first_"+col) ).otherwise(F.col(col)))
            df = df.drop("first_"+col)
        
        return df 
        
    def execute(self, df=None):
        df = self.get_base_all_days(df)
        # df  = self.fill_nan_kpis(df)
        df = self.fill_nan_by_cols(df)
        return df
