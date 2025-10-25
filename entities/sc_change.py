from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma


class ScChange(DataSourceOma):
    """
    Class representing the 'ScChange' data source.

    Attributes:
        - name (str): The name of the data source.
        - delimiter (str): The delimiter used in the data source.
        - struct_type (dict): Dictionary containing column names and their corresponding data types.
        - msisdn (str): The 'msisdn' column name.
        - date (str): The 'date' column name.
        - msisdn_bis (str): The 'msisdn_bis' column name.
        - date_bis (str): The 'date_bis' column name.
        - is_day_sc_change (str): The 'is_day_sc_change' column name.
        - last_code_plan (str): The 'last_code_plan' column name.
        - code_plan (str): The 'code_plan' column name.

    Methods:
        - load_raw_data(self, co_id=None): Loads raw data from the 'ScChange' data source.

    """
    name = 'sc_change'
    delimiter = '|'
    struct_type = {
        'msisdn': LongType(),
        'co_id': LongType(),
        'date_changement': StringType(),
        'ancien_plan': LongType(),
        'ancien_plan_tarifaire': StringType(),
        'nouveau_plan': LongType(),
        'nouveau_plan_tarifaire': StringType()
    }

    msisdn = "msisdn"
    date = "date"
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    is_day_sc_change = "is_day_sc_change"
    last_code_plan = "last_code_plan"
    code_plan = "code_plan"

    def load_raw_data(self, co_id=None):
        """
        Loads raw data from the 'ScChange' data source.

        Args:
            - co_id (int, optional): The company ID. Defaults to None.

        Returns:
            - DataFrame: The DataFrame containing the raw data.
        """
        df = super().load_raw_data(co_id=co_id)
        df = (
            # df.withColumnRenamed('cuse_cust_id', 'cust_id')
            df.withColumnRenamed('date_changement', 'date')
            .withColumnRenamed('ancien_plan', 'origin_code')
            .withColumnRenamed('ancien_plan_tarifaire', 'origin_name')
            .withColumnRenamed('nouveau_plan', 'new_code')
            .withColumnRenamed('nouveau_plan_tarifaire', 'new_name')
        )
        # df = df.withColumn(self.date, F.to_date(F.col(self.date),'dd-MM-yyyy'))
        df = self.correct_date_format(df)

        return df
