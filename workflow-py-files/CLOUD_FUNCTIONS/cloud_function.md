# CLOUD FUNCTIONS
Detail of all pipeline in this project job by job.

## Preprocessing
All scipts regarding this cloud function are located in folder *workflow-py-files/PREPROCESSING*
</br> All scripts are using conf_class.py as configuration file, somes of them use also functions from utils.py, both files are located in *src/conf* folder

> All jobs create object **Table_nba_nbo()** as agent_table to find path and function according to the table preprocessed

> All ouptut of table use precedent object created at the begining of each scripts to save all table in this path with table_name as a variable related to the table preprocessed : **agent_table.TABLE_DICT[table_name]['preprocessing']**

### Preproc_msisdn
* **File**: preproc_msisdn_base.py
* **Function**:  read new snapshot of msisdn_base to create the table and update status of msisdn 

### Preproc_sc
* **File**: preproc_sc.py
* **Function**:  preprocess table sc_change and sc_complement to merge them into table sc_merge, sc_merge is use as table_name for saving output

### Preproc_traffic
* **File**: preproc_traffic.py
* **Function**:  preprocess one by one table traffic_data, traffic_sms, traffic_voice_in,traffic_voice_out and refill the same way

### Preproc_adm
* **File**: adm_first_detected.py
* **Function**:  read new snapshot of adm to create the table and update date of first detected of a new TAC is save for a msisdn given




[//]: # (TODO udpdate name of the file or update file to work with both pipeline with args) 

## Create-features

## Merge-features

