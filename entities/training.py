import datetime
from net.atos.ml.common.hardcoded import Environment

class Training:
    """
    Class representing an Training.

    Attributes:
        - date (str): The date attribute name.
        - type_offer (str): The type of the offer, set to 'regular' by default.
        - name (str): The name of the offer training set, created using the type of the offer and the current date.
        - path_to_save (str): The path to save the offer training set.

    Methods:
        - __init__(self, type_yoxo=False): Constructor method to initialize the Offer instance.

    """

    date = 'date'
    type_offer = 'regular'

    def __init__(self, type_yoxo=False):
        """
        Constructor method to initialize the Offer instance.

        Args:
            - type_yoxo (bool, optional): Whether the offer is of type 'yoxo'. Defaults to False.
        """
        if type_yoxo:
            self.type_offer = 'yoxo'
        self.name = '{}_training_set_ahmad_{}'.format(self.type_offer, datetime.date.today())
        self.path_to_save = Environment.training_path + '/' + self.name
