# Git repository for OMA

[//]: # (TODO add detail about churn use cases for OMA)

## Configuration
All file in src/conf folder are related to configuration files, and are all compressed into conf.zip to be use in cloud functions
### **conf_class.py - Table_nba_nbo()** 
Inside of this configuration file : class Table_nba_nbo is an object that will create all necessaries path and function to manage all table (data source)
#### **Attribut variable**
- *self.TABLE_DICT* is a dictionnary with as key all data source available and values another dictionnary with all necessary values for prediction preprocessing all table, after instanciation of object according gcp bucket path are creating for all table
- *self.GCP_PATH* is a dictionnary with as key a step of prediction pipeline and values will be generated when object is instanciated with accoring gcp path for those steps
#### **Initiation object**
Instance of object Table_nba_nbo :
- Use self.TODAY_DATE to create self.extraction_date, last date available in latest extraction, this date allow to automated prediction pipeline. To by pass any delay regarding lunch of a pipeline self.TODAY_DATE can be pass as an argument 
- Generate path for all table inside of self.TABLE_DICT according to every path needed in all step of prediction pipeline
#### **Functions**
All functions that will use attribut variable of object for any step of prediction pipeline will be located here

### **conf_class.py - Trigger_nba_nbo(Table_nba_nbo)** 
Object Trigger_nba_nbo inherits from Table_nba_nbo to trigger all step of prediction pipeline
#### **Attribut variable**
-*self.GCP_PAth* is updated to add last step of prediction pipeline
#### **Initiation object**
Is instanciated as Table_nba_nbo
#### **Functions**
Principal function of this class is to trigger following step of pipeline, using self.TODAY_DATE and bucket_name as argument to upload empty succes file into bucket_name path

[//]: # (Comment construction)

[//]: # (Path found in conf + function found in utils / details workflow-py-files / conf.zip use for cloud function then details folder by folder)

### **utils.py**
All function related to all python worflows that can be used in mutliple files

### **spark_class.py**

[//]: # (Regarding 2 last point see if it make sense to create/use them first)

## CLOUD_FUNCTION
 
## DATASET_CREATION

### FEATURES

### MERGE_FEATURES

## PREPROCESSING
All preprocessing files to transform raw data in date that can be used to create features, results are save into *nba-nbo-preprocessing* bucket in gcp partition by date.
<br/>Transform:  to cast raw data into good format, check msisdn and ceate df in same format as msisdn base

## Naming convention for uploaded raw data
Extracted files from OMA teams as to respected following convention with dateStart and dateEnd as date of 1st day extracted and last_day of extract : YYYYMMDD -> tableName_dateStart_dateEnd.csv
![Upload data](/naming_convention_data_received.PNG )

<br/> Then OJO teams can automatically push into gcp respecting same convention as tableName as bucket name and dateStart_dateEnd.csv as csv file
![Storage GCP](/naming_convention_storage.PNG)
## Life cycle of bucket


[//]: # (TEST_2_3)

## Git repository structure
3 branches are created on this repository:
- **master** for production linked to a gcp bucket *nba-nbo-use-cases-repo* when push is done using cloud build trigger *repo-nba-nbo-use-cases-push* by cloudbuild.yaml and bash.sh
- **develop** for development linked to a gcp bucket *nba-nbo-use-cases-repo-develop* when push is done using cloud build trigger *repo-nba-nbo-use-cases-develop-push* by cloudbuild_develop.yaml and bash_develop.sh
- **refactor** for old code, not linked to any bucket
