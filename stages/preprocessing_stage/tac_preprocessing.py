from stages.preprocessing_stage.main_preprocessing import Preprocessing
from entities.adm import Adm
from common.utils import *
from stages.preprocessing_stage.main_preprocessing import Preprocessing


class TacPreprocessing(Preprocessing):
    """
    A class for preprocessing TAC data.

    Parameters:
    - entity (Adm): The entity representing TAC data.

    Methods:
    - calc_resolution: UDF to calculate the maximum resolution from a given string.
    - cpu_in_ghz: UDF to extract CPU frequency in GHz from a given string.
    - calc_screen_size_pixles: UDF to calculate the screen size in pixels from a given string.
    - - max_lte: UDF to extract the maximum LTE frequency from a given string.
    - execute: Executes the preprocessing steps on the TAC data.
    """
    # TODO update TAC entity 
    def __init__(self, entity=Adm()):
        super().__init__(entity)

    @staticmethod    
    @udf(returnType=FloatType())
    def calc_resolution(st):
        """
        UDF to calculate the maximum resolution from a given string.

        Args:
        - st (str): The input string containing resolution values.

        Returns:
        - float: The maximum resolution value found in the input string.
        """
        try:
            st = re.findall(r"\d+(?:\.\d+)?", st)
            st = [float(s) for s in st if s]
        except:
            return 0
        if st:
            return max(st)
        return 0

    @staticmethod
    @udf(returnType=FloatType())
    def cpu_in_ghz(st):
        """
        UDF to extract CPU frequency in GHz from a given string.

        Args:
        - st (str): The input string containing CPU frequency values.

        Returns:
        - float: The total CPU frequency in GHz extracted from the input string.
        """
        if not st:
            return 0
        matches = re.findall('(?:\d+x)? *\d+[\.\d+]* *(?:ghz|mhz)', st.lower())
        total = 0
        for st in matches:
            mhz = 'mhz' in st
            st = st.replace('mhz', '').replace('ghz', '').replace('x', '*')
            num = eval(st)
            if mhz:
                total+=num/1000
            else:
                total+=num
        return total
        
    @staticmethod
    @udf(returnType=IntegerType())
    def calc_screen_size_pixles(st):
        """
        UDF to calculate the screen size in pixels from a given string.

        Args:
        - st (str): The input string containing screen size values.

        Returns:
        - int: The calculated screen size in pixels from the input string.
        """
        if not st:
            return 0
        matches = re.match('(\d)+(x(\d)+)+', st.lower())
        if matches:
            match = matches[0]
            match = match.replace('x','*')
            match = eval(match)
            return match
        return 0
    
    @staticmethod
    @udf(returnType=IntegerType())
    def max_lte(st):
        """
        UDF to extract the maximum LTE frequency from a given string.

        Args:
        - st (str): The input string containing LTE frequency values.

        Returns:
        - int: The maximum LTE frequency value found in the input string.
        """
        if not st:
            return 0
        freqs = [int(freq) for freq in re.findall('\d+', st)]
        if freqs:
            return max(freqs)
        return 0 

    def execute(self, df=None):
        """
        Executes the preprocessing steps on the TAC data.

        Args:
        - df (DataFrame): The input DataFrame containing TAC data.

        Returns:
        - DataFrame: The preprocessed DataFrame with selected columns.
        """
        df = df.dropDuplicates(subset=[self.entity.tac])
        df = df.fillna('N/A', subset=list(self.entity.ranking_dict.keys()))
        df = df.fillna(0, subset=self.entity.comparable_features)
        df = df.drop(self.entity.month)
        df = df.replace(self.entity.bool_map, subset = list(self.entity.ranking_dict.keys()))
        df = df.withColumn(self.entity.camera_resolution, self.calc_resolution(F.col(self.entity.camera_resolution)))
        df = df.withColumn(self.entity.nb_cpu_for_mm, self.cpu_in_ghz(F.col(self.entity.nb_cpu_for_mm)))
        df = df.withColumn(self.entity.screen_size_pixels, self.calc_screen_size_pixles(F.col(self.entity.screen_size_pixels)))
        df = df.withColumn(self.entity.lte_frequencies_supported, self.max_lte(F.col(self.entity.lte_frequencies_supported)))
        df = df.withColumn(self.entity.user_int_memory, F.col(self.entity.user_int_memory).cast("float"))
        df = df.select(*(self.entity.cols_to_select))
        return df
        

        