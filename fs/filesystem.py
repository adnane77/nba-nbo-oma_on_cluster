import os
import glob


class LocalFs(object):

    def __init__(self):
        pass

    def open(self, file, mode='rb'):
        return open(file, mode)

    def ls(self, path, prefix=None):
        if not prefix:
            return os.listdir(path)
        else:
            print("Getting files matching: {}/{}*".format(path, prefix))
            return glob.glob("{}/{}*".format(path, prefix))



class FileSystem(object):

    localfs = None
    hdfs = None

    def __init__(self):

        FileSystem.localfs = LocalFs()


    
    @staticmethod
    def getLocalfs():
        if FileSystem.localfs is None:
            FileSystem.localfs = LocalFs()
        return FileSystem.localfs
    

            