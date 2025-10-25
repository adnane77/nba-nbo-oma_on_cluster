Data Requirements
=================

The success of churn prediction relies heavily on the availability and quality of relevant data. In this section, we outline the data needed for churn prediction and provide details about the required data sources, formats, and considerations for ensuring data quality.


.. Sampling
.. ---------

Data Sources
--------------
To effectively predict churn, the following types of data are required:

1. :hoverxref:`BASE DETAILS <base>` : Customer info (BD, Nationality, Gender) details per MSISDN & Contract ID with Contract status (Active/suspended/deactive) & Offer Details including business & technical tags pers offer (Customer Type B2C/B2B, Billing Type Pre/Post Paid, offer name)
2. :hoverxref:`SUBSCRIPTION <subscription>` : Data about customers choosing a pass (Voice, SMS, Data, international or bundled)
3. :hoverxref:`RECHARGE/TOP UP <recharge>` : Daily Aggregation of Refill per MSISDN per Refill details (Channel, Type, Card Model, Amount)
4. :hoverxref:`CDR Voice IN/ OUT <cdrvoice>` : Daily aggregation of mobile Outgoing/Orginating calls count & duration (Onnet/offnet per operator ) per MSISDN 
5. :hoverxref:`CDR SMS <cdrsms>` : Daily aggregation of SMS IN & OUT per MSISDN 
6. :hoverxref:`CDR DATA <cdrdata>` : Daily aggregation of Data Consumption in MB per Rating Group 
7. :hoverxref:`CDR International OUT <cdrinter>`  : Daily Aggregation for international Outgoing/Orginating calls  per country per MSISDN
8. :hoverxref:`HANDSET INFO <handsetinfo>` : Handset details per MSISDN per IMEI first detected on the NW & TAC dictionary
9. :hoverxref:`COMPLAINTS/INCIDENTS & INQUIRIES <complaints>` : Daily Aggregation of complaints & inquiries received per MSISDN per complaint category & resolution details with time stamp 
10. :hoverxref:`MOST USED CELL <mostusedcell>` : Daily Aggregation of the most used cell while receiving or emitting a call/sms/data 
11. :hoverxref:`VOICE NW KPIs <vcnwkpis>`: NW Plane Voice KPI's per RAT (2G/3G/4G/5G) per MSISDN per IMSI per cell 
12. :hoverxref:`DATA NW KPIs  <dtnwkpis>`: NW Plane DATA KPI's per RAT (2G/3G/4G/5G) per MSISDN per IMSI per cell 
13. :hoverxref:`DATA USER PKIs  <dtuserpis>` : User Plane Data KPI's  per IMSI/MSISDN (User)
14. :hoverxref:`EMERGENCY CREDIT <emergency>` : Out of bundle offering shuch as emergency credit. Table to include activuty, type, date….etc



Data Quality Considerations
---------------------------
To ensure the reliability and accuracy of the churn prediction model, the following data quality considerations should be taken into account:

1. Data Completeness: Ensure that all necessary fields are populated for each customer record and minimize missing values.
2. Data Consistency: Check for inconsistencies or discrepancies in data across different sources or timeframes.
3. Data Accuracy: Validate the accuracy of data by performing data audits, cross-referencing with reliable sources, or using data validation techniques.
4. Data Relevancy: Assess the relevance of each data attribute in relation to churn prediction and eliminate irrelevant or redundant variables.

