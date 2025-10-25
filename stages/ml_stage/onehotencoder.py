from sklearn.preprocessing import OneHotEncoder as OHE
import numpy as np

class OneHotEncoder(OHE):
    """
    Custom OneHotEncoder that extends the functionality of the scikit-learn OneHotEncoder.

    This class inherits from the scikit-learn OneHotEncoder and provides additional methods for fitting and transforming
    categorical data into one-hot encoded representation.

    Attributes:
        - features (list): List to store unique features encountered during the fit process.

    Args:
        - **args: Additional arguments to be passed to the scikit-learn OneHotEncoder.

    """
    def __init__(self, **args):
        """
        Initialize the custom OneHotEncoder with the provided arguments.

        Args:
            - **args: Additional arguments to be passed to the scikit-learn OneHotEncoder.

        """
        super().__init__(**args)
        self.features = []

    def fit(self, data):
        """
        Fit the custom OneHotEncoder on the provided data.

        This method processes the input data and identifies unique features to be used for one-hot encoding.

        Args:
            - data (numpy.ndarray or pandas.DataFrame): Input data for fitting the encoder.

        """
        while len(self.features) < data.values.shape[1]:
            self.features.append([])
        for i in range(data.shape[1]):
            new_features = set(list(data.values[:, i])) - set(self.features[i])
            for d in new_features:
                self.features[i].append(d)
        max_len = len(max(self.features, key=len))
        for i in range(len(self.features)):
            res = max_len - len(self.features[i])
            self.features[i] += [self.features[i][-1]] * res
        super().fit(np.array(self.features).T)

    def fit_transform(self, data):
        """
        Fit and transform the custom OneHotEncoder on the provided data.

        This method combines the fit and transform operations in a single step.

        Args:
            - data (numpy.ndarray or pandas.DataFrame): Input data for fitting and transforming the encoder.

        Returns:
            - numpy.ndarray: One-hot encoded representation of the input data.

        """
        self.fit(data)
        return super().transform(data)