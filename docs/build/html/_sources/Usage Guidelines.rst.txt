=================
Usage Guidelines
=================


Feature Creation
-----------------
The  pipeline is automated as follows :    
 1. Weekly push  of  the data sources from the data enginnering Team between every thursday and saturday of the week 
 2. The feature creation pipeline represented by the cloud function **feature_store_automated** is lunched using a cloud scheduler every sunday at 6 a.m.
 3. the last job of feature creation pipeline **trigger_prediction** lunch the prediction pipeline
 4. At  the begining of the  prediction pipeline represented by the cloud function **create_prediction_churn** we check if we  have  a planified camapign for the week if  yes  we go  head  otherwise the pipeline is break.
 
.. note::
    Check if there's any commented code lines in the feature store python file in the feature creation pipeline.


Model Retraining 
-----------------
If the retraining is optional :
    Just  run the notebook
Otherwise  :
 1. run the feature store for the feature creation and Merge the new data  with  the previous prepared features
 2. run the  notebook **train_with_different_evol_calculation.ipynb**
 3. Analyse the results


