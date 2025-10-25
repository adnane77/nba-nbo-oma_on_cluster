from common.hardcoded import Environment
import pickle
from fs.filesystem import FileSystem


class Model:
    """
    Class representing a predictive model for churn prediction.

    Attributes:
        - date (str): The column name for the date feature used in the model.

    Methods:
        - __init__(self, model_index=2): Initializes the Model class with the specified model index.
    """
    date = 'date'
    localfs = FileSystem.getLocalfs()
    # hdfs = FileSystem.getHdfs()

    ohe_info = ''
    model_info = ''

    def __init__(self, model_index='2_2'):
        # super().__init__()
        self.model_index = model_index
        # one_hot_encoder = OneHotEncoder()
        # M2_2_V2_one_hot_encoder.pkl
        self.ohe_path = '{}/M{}/M{}_V2_one_hot_encoder.pkl'.format(
            Environment.model_churn,
            self.model_index,
            self.model_index)
        #print("ohe path : ", self.ohe_path)
        self.model_path = '{}/M{}/M{}_V2_model_v2.dat'.format(
            Environment.model_churn,
            self.model_index,
            self.model_index)
        #print("model_path : ", self.model_path)
        # if not train:
        #     with self.fs.open(self.ohe_path, 'rb') as f:
        #         self.ohe = pickle.load(f)
        #     with self.fs.open(self.model_path, 'rb') as f:
        #         self.model = pickle.load(f)

    @property
    def ohe(self):
        with self.localfs.open(self.ohe_path, 'rb') as f:
            self.ohe_info = pickle.load(f)
        return self.ohe_info

    @property
    def model(self):
        print(f"Model Path : {self.model_path}")
        with self.localfs.open(self.model_path, 'rb') as f:
            self.model_info = pickle.load(f)
        return self.model_info

    def save_ohe(self, ohe):
        with self.localfs.open(self.ohe_path, "wb") as f:
            pickle.dump(ohe, f)

    def save_model_info(self, model):
        # with fs.open(f"gs://models_churn/M2/V2/model_v2.dat", "wb") as f:
        with self.localfs.open(self.model_path, "wb") as f:
            pickle.dump(model, f)

        print("model saved in {}".format(self.model_path))

        # TODO update path for the V2
        # Create entity model this path will come from it
        # self.path_cols_dtypes = 'gs://nba-nbo-testing/M{}/V2/cols_dtypes.csv'.format(self.model_index)
        # self.path_feature_importance = 'gs://nba-nbo-testing/M{}/V2/feature_importance.csv'.format(self.model_index)
        # self.path_model_weights = 'gs://nba-nbo-testing/M{}/V2/model_weights.dat'.format(self.model_index)

