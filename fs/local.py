import os
import glob
from common.hardcoded import Environment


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


if __name__ == '__main__':
    fs = LocalFs()
    print(fs.ls(Environment.raw_data_path, 'msisdn_base'))
