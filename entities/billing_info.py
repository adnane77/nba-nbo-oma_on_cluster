from pyspark.sql.types import *
from data_preparation.data_source import DataSourceOma
from pyspark.sql import functions as F

class BillingInfo(DataSourceOma):
    """
    Class representing the 'billing_info' data source.

    Attributes:
        - name (str): The name of the data source.
        - delimiter (str): The delimiter used in the data source.
        - struct_type (dict): Dictionary containing column names and their corresponding data types.
        - msisdn (str): The 'msisdn' column name.
        - date (str): The 'date' column name (Note: Please uncomment the relevant line if needed).
        - msisdn_bis (str): The 'msisdn_bis' column name.
        - date_bis (str): The 'date_bis' column name.
        - payment_date (str): The 'payment_date' column name.
        - emission_date (str): The 'emission_date' column name.
        - drop_columns (list): List of columns to be dropped during data loading.

    """

    name = 'billing_info'
    delimiter = ';'
    struct_type = {
        'co_id': LongType(),
        'msisdn': LongType(),
        'bill': LongType(),
        'payment_date': StringType(),
        'emission_date': StringType()
    }

    msisdn = "msisdn"
    date = 'date'
    # date        = "refill_date"
    msisdn_bis = "msisdn_bis"
    date_bis = "date_bis"
    payment_date = "payment_date"
    emission_date = "emission_date"

    drop_columns = []

    def load_raw_data(self, co_id=None):
        """
        Loads raw data from the 'billing_info' data source.

        Args:
            - co_id (int, optional): The company ID. Defaults to None.

        Returns:
            - DataFrame: The DataFrame containing the raw data with corrected date formats for 'payment_date' and 'emission_date' columns.
        """
        df = super().load_raw_data(co_id=co_id)
        df = df.withColumn(self.payment_date, F.to_date(F.col(self.payment_date), 'dd-MM-yyyy'))
        df = df.withColumn(self.emission_date, F.to_date(F.col(self.emission_date), 'dd-MM-yyyy'))
        # df = self.correct_date_format(df)
        return df
