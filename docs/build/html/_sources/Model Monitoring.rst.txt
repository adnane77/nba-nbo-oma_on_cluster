Model Monitoring
=================

1. Introduction
----------------

This guide provides comprehensive insights into monitoring the performance and accuracy of your churn prediction model in a production environment.

2. Why is Churn Prediction Model Monitoring Important?
-------------------------------------------------------

In this section, we discuss the significance of ongoing monitoring for a churn prediction model. We address the potential consequences of inaccurate predictions and the importance of maintaining model effectiveness.

3. Key Metrics and Indicators for Churn Prediction
---------------------------------------------------
We outline the essential metrics and indicators that should be monitored for a churn prediction model, including:

1. AI Method Activations Size 
2. “Friday Gift” Takers percentage
3. True Positives percentage out of Takers (Churn Rate after 90 Days for Takers) 
4. CG True Positives percentage (Model Precision) (Churn Rate after 90 Days for CG) 
5. Predicted Churners Retained Customers percentage (KPI#4 – KPI#3) * KPI#2
6. Number of Monthly Retained Customers Thanks to AI Method: KPI#5 * KPI#1
7. Retention Cost per Month: KPI#6 * 1.36 Euro (Campaign Cost)
8. Revenues on All Customer Lifetime Periods with AI: KPI#5 * ARPU (7.63 Euro) 
9. Total Value: KPI#8 - KPI#7
10. EBITDA: KPI#8 - Capex
11. NPV: KPI#9 - Opex (GCP Cost)



4. Monitoring Setup for Churn Prediction
------------------------------------------
For the monitoring setup please refer to the following document : `Show document <_static/DVM.pptx>`_
