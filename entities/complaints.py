from data_preparation.data_source import DataSourceOma
from pyspark.sql.types import *
from pyspark.sql import functions as F
import datetime

class Complaints(DataSourceOma):
    """
    Class representing the 'complaints' data source.

    Attributes:
        - subject (str): The 'subject' column name.
        - msisdn (str): The 'msisdn' column name.
        - date (str): The 'date' column name.
        - name (str): The name of the data source.
        - delimiter (str): The delimiter used in the data source.
        - struct_type (dict): Dictionary containing column names and their corresponding data types.
        - reason (str): The 'reason' column name.
        - resolved (str): The 'resolved' column name.
        - rubrique_name (str): The 'rubrique_name' column name.
        - reason_category (str): The 'reason_category' column name.
        - case_origin (str): The 'case_origin' column name.
        - type_of_call (str): The 'type_of_call' column name.
        - count_complaints (str): The 'COUNT_COMPLAINTS' column name.
        - open_date (str): The 'open_date' column name.
        - close_date (str): The 'close_date' column name.
        - duration (str): The 'duration' column name.
        - count_resolved (str): The 'count_resolved' column name.
        - categories (dict): Dictionary containing complaint categories and their corresponding keywords.
        - subjects (dict): Dictionary containing complaint subjects and their corresponding keywords.
        - drop_columns (list): List of columns to be dropped.

    """

    subject = 'subject'
    msisdn = 'msisdn'
    date = 'date'
    name = 'complaints'
    #delimiter = '#'
    delimiter = ';'

    struct_type = {
        'co_id': LongType(),
        'msisdn': LongType(),
        'customer_id': StringType(),
        'case_origin': StringType(),
        'product': StringType(),
        'subject': StringType(),
        'type_acces': StringType(),
        'type_offer': StringType(),
        'current_status': StringType(),
        'case_id': StringType(),
        'open_date': StringType(),
        'close_date': StringType(),
        'resolution': StringType(),
        'contract_id': StringType(),
        'owner': StringType(),
        'reopened_date': StringType(),
        'segment1': StringType(),
        'segment2': StringType(),
        'rate_plan': StringType(),
        'type_of_call': StringType()
    }
    reason = 'reason'
    resolved = 'resolved'
    rubrique_name = 'rubrique_name'
    reason_category = 'reason_category'
    case_origin = 'case_origin'
    type_of_call = 'type_of_call'
    count_complaints = 'COUNT_COMPLAINTS'
    open_date = 'open_date'
    close_date = 'close_date'
    duration = 'duration'
    count_resolved = 'count_resolved'
    categories = {
        "Customer service inquiries": ["service client", "assistance", "sav", "client", "crm", "conseil", "soutien", "aide", "information", "support", "contact", "appel", "communication", "relation"],
        "Billing and payment": ["facturation", "paiement", "solde", "montant", "tarifaire", "frais", "dette", "recharge", "transactions", "chque", "bancaires", "prix", "tarif", "cout", "facture", "remboursement", "crdit", "dbit", "transfert"],
        "Contract terms and conditions": ["contrat", "accord", "clause", "obligation", "engagement", "rsiliation", "rupture", "annulation", "modification", "changement"],
        "Subscribed services and offers": ["services", "offres", "forfait", "promotion", "remise", "fidlisation", "cadeaux", "programme", "livraison", "application", "offre", "service", "produit", "abonnement", "forfait", "promotion", "remise", "fidlisation", "programme", "bonus"],
        "Network and connectivity issues": ["rseau", "connectivit", "dbit", "dsactivation", "rejet", "injection", "crasement", "dysfonctionnement", "dtaille", "churn", "connexion", "internet", "signal", "signalisation", "vitesse", "couverture", "panne"],
        "Mobile phone issues": ["tlphone", "mobile", "sim", "pukpin", "2g3g4g", "4g", "dblocage", "blocage", "dactivation", "rupture", "tlphone", "mobile", "smartphone", "appareil", "applications", "fonctionnalits", "batterie", "sonnerie", "sms", "mms"],
        "Technical support and equipment": ["matriel", "quipement", "installation", "configuration", "diagnostic", "rparation", "maintenance", "mise jour", "upgrade", "remplacement"],
        "Changes and updates to accounts": ["compte", "profil", "identifiant", "mot de passe", "adresse", "titulaire", "changement", "modification", "ajout", "suppression"],
        "Promotions and discounts": ["promotion", "remise", "rduction", "offre", "bonus", "cadeau", "avantage", "privilge", "fidlisation", "rabais"],
        "International and roaming services": ["international", "itinrance", "roaming"],
        "Marketing and advertising": ["marketing", "publicit", "pub", "publipostage", "communication", "campagne", "annonce", "prospection", "proposition", "partenariat", "publipostage", "email", "sms", "appel", "fax", "courrier", "mdias", "mdiatisation", "presse"],
        "Online shopping and e-boutique": ["achat", "vente", "boutique", "e-boutique", "en ligne", "commande", "panier", "facture", "paiement", "livraison", "retour", "change", "remboursement", "garantie"],
        "Miscellaneous": []
    }
    subjects = {
        "Assistance": ['assist'],
        "Complaint": ['rclam'],
        "Information": ['information'],
        "Account Management": ['compte', 'gestion', 'modification', 'mise a jour', 'profil'],
        "Cancellation": ['rsil', 'rsiliation'],
        "Miscellaneous": []
    }
    drop_columns = ['COUNT_COMPLAINTS']
    # TODO use date format var to test
    def load_raw_data(self, co_id=None):
        """
        Loads raw data from the 'complaints' data source.

        Args:
            - co_id (int, optional): The company ID. Defaults to None.

        Returns:
            - DataFrame: The DataFrame containing the raw data.
        """
        df = super().load_raw_data(encoding_type='ISO-8859-1',co_id=co_id)
        df = df.dropDuplicates(['case_id'])
        # TODO here update date format in relation with date
        # if self.end_date == datetime.date(2022, 9, 14):
        #     date_format = 'yyyyMMdd'
        #     date_format_close = 'yyyy-MM-dd'
        # else:
        #     date_format = 'dd-MM-yyyy'
        #     date_format_close = 'dd-MM-yyyy'
        df = df.withColumn("date", F.to_date(df["open_date"], "yyyyMMdd"))
        df = df.withColumn("open_date", F.to_date(df["open_date"], "yyyyMMdd"))
        df = df.withColumn("close_date", F.to_date(df["close_date"], "yyyy-MM-dd"))
        return df
