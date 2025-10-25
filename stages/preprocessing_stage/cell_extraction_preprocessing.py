from common.utils import *
from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.cell_extraction import CellExtraction

class CellExtractionPreprocessing(Preprocessing):

    def __init__(self,entity=CellExtraction(),min_date_init=None,max_date_init=None,cell_dict=None):
        super().__init__(entity,min_date_init,max_date_init)
        self.cell_dict = cell_dict
        self.cols_to_fill = [self.entity.mcc,self.entity.mnc,
                            #  self.entity.category,
                             self.entity.lac,self.entity.sac]

    def add_cgi(self,df):
        df = df.withColumn(self.entity.cgi, F.concat_ws('', 'mcc', 'mnc', 'lac', 'sac'))
        # df  =  df.join(self.cell_dict,on=self.cols_to_fill,how = "left")
        return df       
            
    def execute(self, df=None):
        df = df.dropDuplicates()
        print('preproc start')
        # df.show(2)
        df  = self.add_cgi(df)
        # TODO remove print of df
        # print('preproc joined with cell')
        df.show(2)
        return df
