from common.utils import Utils
from entities.prediction import Prediction as PredictionEntity
from common.hardcoded import LabelAttributes
from data_preparation.needed_imports import *
import pandas as pd
import sys
import subprocess
subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'xgboost==1.6.2'])
subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'scikit-learn==1.0.2'])
subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-U','imbalanced-learn'])
subprocess.check_call([sys.executable, '-m', 'pip', 'install', 'hyperopt'])
import sklearn
print(sklearn.__version__)
import xgboost as xgb
from stages.ml_stage.onehotencoder import OHE,OneHotEncoder
import gc
from sklearn.decomposition import PCA
from imblearn.under_sampling import NeighbourhoodCleaningRule
from sklearn.metrics import f1_score
from hyperopt import fmin, tpe, hp, STATUS_OK, Trials
from tqdm import tqdm
from common.hardcoded import Environment


class TrainingBestParams():
    cols_to_drop =['msisdn', 'date', 'plan_name', 'ACTIV_date', 'voice_hours', 'IS_SUSP_S01', 'IS_SUSP_S03', 'is_REHAB_S03', 'is_REHAB_S01', 'is_RESIL', 'is_ACTIV', 'streak_counter',
#              'BECOMES_REHAB_S01', 'co_id',
             'plan_name', 'voice_hours', 'toexcludefromnbanboscope', 'id_sc_change','TAC']
    cast_cols = ['MOST_USED_lac_M-3','MOST_USED_lac_M-2','MOST_USED_lac_M-1','MOST_USED_sac_M-3','MOST_USED_sac_M-2','MOST_USED_sac_M-1']
    
    # Set up the hyperparameter space
    space = {
        'learning_rate': hp.uniform('learning_rate', 0.008, 1),
        'max_depth': hp.quniform('max_depth', 1, 10, 1),
        'min_child_weight': hp.quniform('min_child_weight', 1, 10, 1),
        'subsample': hp.uniform('subsample', 0.1, 1),
        'colsample_bytree': hp.uniform('colsample_bytree', 0.1, 1),
        'gamma': hp.uniform('gamma', 0.1, 1),
        'reg_alpha': hp.uniform('reg_alpha', 0.1, 1),
        'reg_lambda': hp.uniform('reg_lambda', 0.1, 1),
        'scale_pos_weight': hp.uniform('scale_pos_weight', 1, 100),
    #     'n_estimators':hp.uniform('n_estimators', 1, 10)
    }
    
    def __init__(self,model_entity,bucket_name,training_paths,testing_paths,model_offer,tuning_batch_border,tuning_batch_len,batch_size,target_size=26000,ohe=None):
        """_summary_

        Args:
            model_entity (_class_): _Model Entity to define with index of model_
            bucket_name (_string_): _bucket name of training set in GCP_
            prefix_training_path (_string_): _folder inside of training bucket in GCP_
            training_date (_list_): _dates (datetime.date) to use for training_
            testing_date (_list_): _dates (datetime.date) to use for testing_
            model_offer (_string_): _to use to filter plan code (regular, yoxo, all)_
            tuning_batch_border (_int_): _index of 1st element of training set to use for tuning_
            tuning_batch_len (_int_): _description_
            batch_size (_int_): _size of training and testing batch_
            target_size (int, optional): _size of target for campaign_. Defaults to 26000.
            ohe (_booleen_, optional): _to use if ohe was fit previously, it will be load from model_entity_. Defaults to None.
        """
        # TODO instead of getting training set by bucket name and list of training date use Offer Entity that can load training set and create filter by month so get training and test date as list of integer for example
        
        self.stage_type = 'training'
        self.model_entity = model_entity
        self.entity = PredictionEntity(self.model_entity.model_index)
        self.bucket_name = bucket_name
        self.training_paths = training_paths
        self.testing_paths = testing_paths
        self.model_offer = model_offer
        self.tuning_batch_border = tuning_batch_border
        self.tuning_batch_len = tuning_batch_len
        self.target_size = target_size
        self.batch_size = batch_size
        if ohe:
            self.ohe  = self.model_entity.ohe
        else:
            self.ohe = ohe
        print('Init training of {}'.format(self.model_offer))
    
    @staticmethod
    def reduce_dims(df, pca):
        if pca is None:
            pca = PCA(n_components=10).fit(df)
        return pca.transform(df)
    @staticmethod
    def undersample(sampler,X, y):
        return sampler.fit_resample(X, y)
    @staticmethod
    def inverse_dims(df, sampler):
        return df.loc[sampler.sample_indices_]
    
    def get_batch(self,paths, columns=None, ignore=False, bill=None,cast_int=None):
        final_df = []
        for p in paths:
            input_path = 'hdfs://meditelprod/{}/{}'.format(Environment.training_path,p)
            print("Input Path :", input_path)
            df = Utils.spark.read.parquet(input_path)
            df.show()
            df = df.toPandas()
            final_df.append(df)
        df = pd.concat(final_df)
        df.loc[df['WIFI_CAPABLE']=='y', 'WIFI_CAPABLE'] = '1'
        if ignore:
            df = df[df['toexcludefromnbanboscope']=='No'].reset_index(drop=True)
        if bill:
            df = df[df['bill']==bill]
        if cast_int:
            for col in cast_int:
                df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0).astype(int)
        
        return df.reset_index(drop=True)  
    
    def fitting_ohe(self):
        if not self.ohe:
            ohe = OneHotEncoder(handle_unknown='ignore')
            print(self.training_paths+self.testing_paths)
            for path in tqdm(self.training_paths+self.testing_paths):
                df = self.get_batch([path])
                # df = self.get_batch([path] columns=self.entity.discrete_features+['toexcludefromnbanboscope'])
                ohe.fit(df[self.entity.discrete_features].fillna('Unknown'))
                self.ohe = ohe
                print('saving ohe')
                self.model_entity.save_ohe(self.ohe)

    # Define objective function for hyperparameter tuning
    def objective(self,params):
        params_ = {
            'objective': 'binary:logistic',
            'booster': 'gbtree',
            'learning_rate': params['learning_rate'],
            'max_depth': int(params['max_depth']),
            'min_child_weight': int(params['min_child_weight']),
            'subsample': params['subsample'],
            'colsample_bytree': params['colsample_bytree'],
            'gamma': params['gamma'],
            'reg_alpha': params['reg_alpha'],
            'reg_lambda': params['reg_lambda'],
            'scale_pos_weight': params['scale_pos_weight'],
            'n_jobs': -1,
            'verbosity': 1
        }
    #     num_boost_round = int(params['n_estimators'])
        model = xgb.train(params=params_, dtrain=xgb.DMatrix(self.X_train, self.y_train))#, num_boost_round=num_boost_round)
        preds = model.predict(xgb.DMatrix(self.X_test))
        #K=self.target_size
        sorted_pairs = sorted(zip(preds, self.y_test), key=lambda x: x[0], reverse=True)
        #K=len(sorted_pairs[1])
        print("Type sorted", type(sorted_pairs)) 
        print("List size : ",len(sorted_pairs))
        print("List paires: ", sorted_pairs)
        size_k = 0
        for k, v in sorted_pairs:
            if v == 1 :
                size_k += 1

        K = size_k 

        y_k = [sorted_pairs[i][1] for i in range(K)]
        
        print("somme y_k", sum(y_k))
        print("somme y_test", sum(self.y_test))
        recall = sum(y_k)/sum(self.y_test) if sum(self.y_test) != 0 else 0
        print("Recall : ", recall)
        precision = sum(y_k)/len(y_k) if len(y_k) != 0 else 0
        print("Precision : ",precision)
        f1 = 2 * (precision * recall) / (precision + recall) if precision != 0 and recall != 0 else 0
        return {'loss': -precision, 'status': STATUS_OK}

    def hyperparam_tuning(self):
        print("Path : ", self.training_paths)
        X_train = self.get_batch(self.training_paths[self.tuning_batch_border:self.tuning_batch_border+self.tuning_batch_len],cast_int=self.cast_cols).drop(columns=self.cols_to_drop)
        # TODO use filter_scope instead of filter_plan
        # X_train = filter_plan(X_train, 'regular').reset_index(drop=True)
        print('ok')
        X_train = FilterSet().filter_plan(X_train, self.model_offer,pandas=True).reset_index(drop=True)
        X_train, y_train = X_train.drop(LabelAttributes.label_susp_s03, axis=1), X_train[LabelAttributes.label_susp_s03]
        print('ok')
        encoded_features = self.ohe.transform(X_train[self.entity.discrete_features].fillna('Unknown'))
        encoded_df = pd.DataFrame(encoded_features.toarray(), columns=self.ohe.get_feature_names_out(self.entity.discrete_features))
        print('ok')
        X_train.drop(columns=self.entity.discrete_features, inplace=True)
        X_train = pd.concat([X_train, encoded_df], axis=1)

        print("Undersampling started...")
        pca = None
        sampler = NeighbourhoodCleaningRule(n_neighbors=5)
        reduced = self.reduce_dims(X_train, pca)
        under_x, under_y = self.undersample(sampler,reduced, y_train)
        X_train = X_train.loc[sampler.sample_indices_]
        y_train = y_train.loc[sampler.sample_indices_]
        print(under_x.shape, under_y.shape, sampler.sample_indices_.shape)
        del(under_x, under_y, reduced)
        gc.collect()
        print("Undersampling finished...")
        #######################################################

        X_test = self.get_batch([self.testing_paths[0]],cast_int=self.cast_cols).drop(columns=self.cols_to_drop)
        X_test = FilterSet().filter_plan(X_test, self.model_offer,pandas=True).reset_index(drop=True)
        X_test, y_test = X_test.drop(LabelAttributes.label_susp_s03, axis=1), X_test[LabelAttributes.label_susp_s03]
        print('ok')
        #######################################################



        ########################################################

        encoded_features = self.ohe.transform(X_test[self.entity.discrete_features].fillna('Unknown'))
        encoded_df = pd.DataFrame(encoded_features.toarray(), columns=self.ohe.get_feature_names_out(self.entity.discrete_features))

        X_test.drop(columns=self.entity.discrete_features, inplace=True)
        X_test = pd.concat([X_test, encoded_df], axis=1)
        self.X_test = X_test
        self.y_test = y_test
        self.X_train = X_train
        self.y_train = y_train
        
        ########################################################
        
        trials = Trials()
        best = fmin(fn=self.objective, space=self.space, algo=tpe.suggest, max_evals=50, trials=trials)   
        
        print("Best hyperparameters:")
        print(best)

        # Train the final model with the best hyperparameters
        best_params = {
            'objective': 'binary:logistic',
            'booster': 'gbtree',
            'learning_rate': best['learning_rate'],
            'max_depth': int(best['max_depth']),
            'min_child_weight': int(best['min_child_weight']),
            'subsample': best['subsample'],
            'colsample_bytree': best['colsample_bytree'],
            'gamma': best['gamma'],
            'reg_alpha': best['reg_alpha'],
            'reg_lambda': best['reg_lambda'],
            'scale_pos_weight': best['scale_pos_weight'],
        #     'n_estimators': int(best['n_estimators']),
            'n_jobs': -1,
            'verbosity': 1
        }
        return best_params
    
    def train_incremental(self,params):
        model=None
        final_model=None
        bar = tqdm(range(len(self.training_paths)))
        for i in range(0, len(self.training_paths), self.batch_size):
            X = self.get_batch(self.training_paths[i:i+self.batch_size],cast_int=self.cast_cols).drop(columns=self.cols_to_drop)
            X = FilterSet().filter_plan(X, self.model_offer,pandas=True).reset_index(drop=True)
            X, y = X.drop(LabelAttributes.label_susp_s03, axis=1), X[LabelAttributes.label_susp_s03]
            if len(y[y==1])==0:
                print(f'Batch: {i} Seems to be broken!')
                continue

            encoded_features = self.ohe.transform(X[self.entity.discrete_features].fillna('Unknown'))
            encoded_df = pd.DataFrame(encoded_features.toarray(), columns=self.ohe.get_feature_names_out(self.entity.discrete_features))

            X.drop(columns=self.entity.discrete_features, inplace=True)
            X = pd.concat([X, encoded_df], axis=1)
            xgbtrain = xgb.DMatrix(X, y)

            if not model:
                model = xgb.train(dtrain=xgbtrain, params=params)
            else:
                model = xgb.train(dtrain=xgbtrain, params=params, xgb_model=model)
            bar.set_description(f"Churn rate: {round(y.mean(),3)}, Churners: {y.sum()}")#, AUC: {round(auc, 3)}")
            bar.update(self.batch_size)
            del X, y, xgbtrain
            gc.collect()
        bar.close()
        print('saving model')
        self.model_entity.save_model_info(model)        
        return model
    
    def testing_model(self,params,model):
        bar = tqdm(range(len(self.testing_paths)))
        for i in range(0, len(self.testing_paths), self.batch_size):
        #     X = get_batch(testing_paths[i:i+batch_size],cast_int=cast_cols).drop(columns=cols_drop)
            X = self.get_batch(self.testing_paths[i:i+self.batch_size],cast_int=self.cast_cols).drop(columns=self.cols_to_drop)
            X = FilterSet().filter_plan(X, self.model_offer,pandas=True).reset_index(drop=True)
            X, y = X.drop(LabelAttributes.label_susp_s03, axis=1), X[LabelAttributes.label_susp_s03]

            if len(y[y==1])==0:
                print(f'Batch: {i} Seems to be broken!')
                continue

            encoded_features = self.ohe.transform(X[self.entity.discrete_features].fillna('Unknown'))
            encoded_df = pd.DataFrame(encoded_features.toarray(), columns=self.ohe.get_feature_names_out(self.entity.discrete_features))

            X.drop(columns=self.entity.discrete_features, inplace=True)
            X = pd.concat([X, encoded_df], axis=1)
            xgbtrain = xgb.DMatrix(X, y)

            if not model:
                model = xgb.train(dtrain=xgbtrain, params=params)
            else:
                model = xgb.train(dtrain=xgbtrain, params=params, xgb_model=model)
            bar.set_description(f"Churn rate: {round(y.mean(),3)}, Churners: {y.sum()}")#, AUC: {round(auc, 3)}")
            bar.update(self.batch_size)
            del X, y, xgbtrain
            gc.collect()
        bar.close()        
    
    def execute(self,df=None):
        print('Fitting ohe')
        self.fitting_ohe()
        print('Finding best parameter for target size {}'.format(self.target_size))
        best_params = self.hyperparam_tuning()
        print(best_params)
        print('Training model incrementaly')
        model = self.train_incremental(best_params)
        print('Testing model')
        self.testing_model(best_params,model)
        # return model
    
