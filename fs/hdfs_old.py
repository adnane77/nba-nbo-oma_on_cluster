'''
Created on Apr 18, 2024

@author: badr
'''
import os
import glob
from common.hardcoded import Environment
from pyspark.sql import SparkSession

class Hdfs(object):
    '''
    classdocs
    '''
    fs=None
    jvm=None
    hadoop = None


    def __init__(self):
        '''
        Constructor
        '''
        if Environment.spark is None:
            Environment.spark = SparkSession\
                    .builder\
                    .appName("Spark_SQL")\
                    .config('spark.sql.debug.maxToStringFields', 2000)\
                    .config('spark.debug.maxToStringFields', 2000) \
                    .getOrCreate()

        self.jvm = Environment.spark.sparkContext._jvm
        fs_root = self.jvm.java.net.URI.create("/")
        conf = Environment.spark.sparkContext._jsc.hadoopConfiguration()
        self.fs = self.jvm.org.apache.hadoop.fs.FileSystem.get(fs_root, conf)
        
    
    def open(self, file, mode='rb'):
        return self.fs.open(file);
    
    def ls(self, path, prefix=None):
        if not prefix:
            path_glob = self.jvm.org.apache.hadoop.fs.Path(os.path.join(path, "*"))
        else:
            path_glob = self.jvm.org.apache.hadoop.fs.Path(os.path.join(path, "{}*".format(prefix)))
        status_list = self.fs.globStatus(path_glob);
        
        return [x.getPath() for x in status_list]

if __name__ == '__main__':
    pass
    fs = Hdfs()
    for p in fs.ls(Environment.raw_data_path, 'msisdn_base'):
        for line in fs.open(p):
            print(line)

    
    