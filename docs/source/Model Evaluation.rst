Model Evaluation
=================

Cumulative Gain Curve
----------------------
The cumulative gain curve is used to evaluate the performance of a model or strategy in predicting a specific outcome. It shows how effectively the model identifies positive instances as you analyze a gradually increasing portion of the dataset. By comparing the cumulative gain curve of the model with a baseline curve, you can determine whether the model's predictions are better than random guessing. 

    .. figure:: _static/cumilative_gain_curve.png
        :align: center
        :width: 450px

ROC Curve
----------
The ROC (Receiver Operating Characteristic) curve is used to assess the performance of binary classification models. It plots the True Positive Rate (sensitivity) against the False Positive Rate as the classification threshold changes. The curve helps gauge how well the model distinguishes between classes. A perfect classifier's ROC curve would reach the top-left corner, while a random classifier's curve is diagonal. The area under the ROC curve (AUC) summarizes overall performance

    .. figure:: _static/roc_curve.png
        :align: center
        :width: 450px

Precision-Recall Curve
-----------------------
The Precision-Recall curve is a graph that showcases how well a binary classification model balances precision and recall at different decision thresholds. Precision measures accurate positive predictions, while recall gauges how well the model finds all actual positives. The curve's shape reveals the trade-off between these metrics. High precision and recall are ideal, forming a curve that approaches the top-right corner.

    .. figure:: _static/precision_recall_curve.png
        :align: center
        :width: 450px

Recall / Precision Evolution 
-----------------------------
The two tables show the evolution between the Recall / Precision and the threshold of the target group. They also compare between our model and a random model.

.. raw:: html

        <div style="display: flex; align-items: center;">
            <div>
                <img src="_static/recall.png" width="2100">
                
            </div>
            
            <p style="margin-left: 10px;">

            </p>
            
            <div>
                <img src="_static/precision.png" width="2310">
                
            </div>
            
        </div>

