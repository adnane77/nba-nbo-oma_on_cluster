from common.utils import Utils
from stages.preprocessing_stage.main_preprocessing import Preprocessing
import pyspark.sql.functions as F
from pyspark.sql.functions import regexp_extract
from pyspark.sql.functions import col, udf
from pyspark.sql.types import IntegerType, StringType, FloatType, BooleanType
from entities.complaints import Complaints
import re


class ComplaintsPreprocessing(Preprocessing):
    """
    A class representing the preprocessing logic for complaints data.

    This class extends the Preprocessing class and provides methods to preprocess complaints data.
    It includes functions to remove non-French characters, split the 'product' column into separate columns,
    clean text data, and classify the 'subject' column based on predefined categories.

    Attributes:
        - entity (Complaints): An instance of the Complaints entity class.
        - categorical_cols (list): A list of column names containing categorical data.

    Methods:
        - __init__(self, entity=Complaints()): Initialize the ComplaintsPreprocessing object.
        - remove_non_french_characters(text: str) -> str: Remove non-French characters from the input text.
        - split_product(self, df): Split the 'product' column into separate columns.
        - clean_text(self, df, columns): Clean text data in the specified columns.
        - classify_subject(subject): Classify the 'subject' column into predefined categories.
        - execute(self, df=None): Execute the preprocessing steps on the input DataFrame.

    """
    def __init__(self, entity=Complaints()):
        super().__init__(entity)
        self.categorical_cols = [self.entity.subject, self.entity.reason, self.entity.case_origin]

    @staticmethod
    @udf(StringType())
    def remove_non_french_characters(text: str) -> str:
        """
        Remove non-French characters from the input text.

        Args:
            - text (str): The input text.

        Returns:
            - str: The text with non-French characters removed.
        """
        if not text:
            return ""
        # Remove non-French characters using a regular expression
        text = ' '.join(re.sub(r'[^a-zA-Zàâçéèêëîïôûùüÿñæœ\d\s]', '', text).split()).lower()
        # Replace remaining non-ASCII characters with their ASCII equivalents
        text = text.encode('ascii', 'ignore').decode('ascii')
        return text

    def split_product(self, df):
        """
        Split the 'product' column into separate columns.

        Args:
            - df: The input DataFrame.

        Returns:
            - df: The DataFrame with the 'product' column split into separate columns.
        """
        df = df.withColumn(self.entity.subject, regexp_extract(df["product"], "^(.*?)\|", 1))
        df = df.withColumn(self.entity.rubrique_name, regexp_extract(df["product"], "^.*?\|(.*?)\|", 1))
        df = df.withColumn(self.entity.reason, regexp_extract(df["product"], "^.*?\|.*?\|(.*?)$", 1))
        df = df.drop('product')
        return df

    def clean_text(self, df, columns):
        """
        Clean text data in the specified columns.

        Args:
            - df: The input DataFrame.
            - columns (list): A list of column names containing text data.

        Returns:
            - df: The DataFrame with cleaned text data in the specified columns.
        """
        for col in columns:
            df = df.withColumn(col, ComplaintsPreprocessing.remove_non_french_characters(F.col(col)))
        return df
    @staticmethod
    @udf(StringType())
    def classify_subject(subject):
        """
        Classify the 'subject' column into predefined categories.

        Args:
            - subject: The 'subject' value.

        Returns:
            - str: The category of the 'subject'.
        """
        if not subject:
            return ""
        max_matches = 0
        category = "Miscellaneous"
        # Iterate over categories and count number of matching keywords
        for cat, keywords in Complaints.subjects.items():
            matches = sum(1 for keyword in keywords if keyword.lower() in subject.lower())
            if matches > max_matches:
                max_matches = matches
                category = cat
        return category
    def execute(self, df=None):
        """
        Execute the preprocessing steps on the input DataFrame.

        Args:
            - df: The input DataFrame.

        Returns:
            - df: The preprocessed DataFrame.
        """
        df = self.split_product(df=df)
        df = self.clean_text(df=df, columns=self.categorical_cols)
        df = df.withColumn(self.entity.subject,
                           ComplaintsPreprocessing.classify_subject(F.col(self.entity.subject)))
        df = df.filter((F.col(self.entity.subject) == "Complaint") | (F.col(self.entity.subject) == "Cancellation"))
        df = self.get_base_all_days(df=df)
        df = df.na.fill("", self.categorical_cols)
        df = df.select(self.entity.msisdn, self.entity.date, self.entity.open_date, self.entity.close_date, self.entity.case_origin,
                       self.entity.subject, self.entity.reason)
        return df
