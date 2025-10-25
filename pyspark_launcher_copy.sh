#!/usr/bin/bash

# Define variables
PYSPARK_PYTHON=/usr/bin/python3.7
PYSPARK_DRIVER_PYTHON=/usr/bin/python3.7
PYSPARK_APP=feature_store.py
KEYTAB_PATH=/opt/keytabs/op_user1.keytab
PRINCIPAL=op_user1@MEDITEL.PROD
   
# Kerberos authentication
kinit -kt $KEYTAB_PATH $PRINCIPAL

# Define Spark submit command
spark-submit \
--master yarn \
--deploy-mode client \
--driver-memory 8G \
--executor-cores 8 \
--executor-memory 8G \
--conf "spark.eventLog.enabled=true" \
--conf "spark.debug.maxToStringFields=100" \
--queue "default" \
--conf "spark.dynamicAllocation.enabled=true" \
--conf "spark.shuffle.service.enabled=true" \
--conf "spark.dynamicAllocation.minExecutors=1" \
--conf "spark.pyspark.python=/usr/bin/python3.7" \
--conf "spark.pyspark.driver.python=/usr/bin/python3.7" \
--py-files nba-nbo-oma.zip \
$PYSPARK_APP regular 2>&1 | tee log_pysprk__"$(date +%Y%m%d%H%M)".log

# Check if spark-submit was successful
if [ $? -eq 0 ]; then
  echo "PySpark job completed successfully."
else
  echo "PySpark job failed."
  exit 1
fi
