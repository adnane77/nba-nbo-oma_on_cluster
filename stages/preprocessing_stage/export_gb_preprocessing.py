from common.utils import *
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.export_gb import ExportGB

class ExportGBPreprocessing(Preprocessing):

    def __init__(self,entity=ExportGB(),min_date_init=None,max_date_init=None):
        super().__init__(entity,min_date_init,max_date_init)
        self.cols_to_fill = [self.entity.k9,self.entity.k12]

    def fill_nan_kpis(self,df):
 
        cols = [self.entity.k9,self.entity.k12]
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
