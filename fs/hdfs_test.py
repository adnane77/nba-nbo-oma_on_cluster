import json
import requests

from datetime import datetime
from requests_kerberos import HTTPKerberosAuth
from spnego import KerberosKeytab


class HdfsError(Exception):
    """Base error class.

  :param message: Error message.
  :param args: optional Message formatting arguments.

  """

    def __init__(self, message, *args, **kwargs):
        self.message = message % args if args else message
        super(HdfsError, self).__init__(self.message)
        self.exception = kwargs.get("exception")


class HDFSKerberos:
    auth = None
    namenode_url = "https://10.129.149.37:9871"

    def __init__(self, namenode_url="https://10.129.149.37:9871", keytab="/opt/keytabs/op_user1.keytab",
                 principal="op_user1@MEDITEL.PROD") -> None:
        self.namenode_url = namenode_url
        keytab_key = KerberosKeytab(keytab, principal)
        self.auth = HTTPKerberosAuth(principal=keytab_key)

    def list(self, filepath, status=False):
        url = f"{self.namenode_url}/webhdfs/v1/{filepath}?op=LISTSTATUS"

        session = requests.Session()
        session.trust_env = False

        response = session.get(url, auth=self.auth, verify=False)
        print("Status Code : ", response.status_code)
        
        if response.status_code == 200:
            contents = response.content.decode()
            statuses = json.loads(contents)['FileStatuses']['FileStatus']
            if len(statuses) == 1 and not statuses[0]['pathSuffix']:
                raise HdfsError('%r is not a directory.', filepath)
            if status:
                return [(s['pathSuffix'], s) for s in statuses]
            else:
                return [s['pathSuffix'] for s in statuses]
        else:
            raise HdfsError("HDFS path does not exist. Check error %r ", response.content)

    def exists(self, filepath):
        try:
            self.list(filepath)
            return True
        except HdfsError as e:
            return False

    def read(self, filepath, offset=None, length=None, buffer_size=None, ):

        url = f"{self.namenode_url}/webhdfs/v1/{filepath}?op=OPEN"
        if offset is not None and length is not None:
            if offset > 0 and length > 0:
                url = f"{url}&offset={offset}&length={length}"
                if buffer_size is not None:
                    if buffer_size > 0:
                        url = f"{url}&bufferSize={buffer_size}"

        session = requests.Session()
        session.trust_env = False
        response = session.get(url, auth=self.auth, verify=False)
        if response.status_code == 200:
            contents = response.content.decode()
            print(contents)
        else:
            print(f"Content output : {response.content}")
            raise HdfsError('Error for reading the file %r, could you check the path', filepath)

    def write(self, filepath, data, overwrite=False, permission=None, blocksize=None,
              replication=None, buffer_size=None, append=False):

        if append:
            if overwrite:
                raise ValueError('Cannot both overwrite and append.')
            if permission or blocksize or replication:
                raise ValueError('Cannot change file properties while appending.')
            print(f"Appending to {filepath}")
            response = self.append(filepath, data=data, buffer_size=buffer_size)
        else:
            url = f"{self.namenode_url}/webhdfs/v1/{filepath}?op=CREATE"
            if overwrite:
                url = f"{url}&overwrite={overwrite}"
            if permission is not None:
                url = f"{url}&permission={permission}"
            if blocksize is not None:
                url = f"{url}&blocksize={blocksize}"
            if replication is not None:
                url = f"{url}&replication={replication}"
            if buffer_size is not None:
                url = f"{url}&buffersize={buffer_size}"

            session = requests.Session()
            session.trust_env = False
            response = session.put(url, auth=self.auth, allow_redirects=False, verify=False)

            if response.status_code == 307:
                redirect_url = response.headers['Location']
                response = session.put(redirect_url, auth=self.auth, data=data, allow_redirects=False, verify=False)

                if response.status_code == 201:
                    print(f"Data is written successfully into {filepath}")
                else:
                    raise HdfsError("Error for writing data to HDFS : %r - %r", response.status_code, response.text)
            else:
                raise HdfsError("Error initiating file creation in HDFS : %r - %r", response.status_code, response.text)

    def append(self, filepath, data, buffer_size=None):
        url = f"{self.namenode_url}/webhdfs/v1/{filepath}?op=APPEND"
        if buffer_size is not None:
            if buffer_size > 0:
                url = f"{url}&bufferSize={buffer_size}"

        session = requests.Session()
        session.trust_env = False
        response = session.post(url, auth=self.auth, allow_redirects=False, verify=False)

        if response.status_code == 307:
            redirect_url = response.headers['Location']
            response = session.post(redirect_url, auth=self.auth, data=data, allow_redirects=False, verify=False)
            if response.status_code == 200:
                print(f"Data is appended successfully into {filepath}")
            else:
                raise HdfsError("Error appending data to HDFS : %r - %r", response.status_code, response.text)
        else:
            raise HdfsError("Error initiating file append in HDFS : %r - %r", response.status_code, response.text)

    def upload(self):
        pass

    def download(self):
        pass


if __name__ == '__main__':
    hdfs_client = HDFSKerberos(keytab="/opt/keytabs/op_user1.keytab", principal="op_user1@MEDITEL.PROD")
    # check list files
    directory = "/user/op_user1/offload/input/20250312/00/pps/data"
    files = hdfs_client.list(directory, status=False)
    prefix = "part"
    filtered_files = [f for f in files if f.startswith(prefix)]

    for filename in filtered_files:
       print(filename)

    # Open and read file
    #hdfs_file_path = "/user/op_user1/offload/input/20240710/00/pps/data/edge3r.prod.meditel.int-2.1720569507089"
    #hdfs_client.read(hdfs_file_path)
    #hdfs_client.list(filepath="/user/op_user1/churn/data/nba-nbo-preprocessing/msisdn_base/year=2024/")
    
    interval_paths= ['/user/op_user1/churn/data/nba-nbo-preprocessing/msisdn_base/year=2025/month=1/day=31','/user/op_user1/churn/data/nba-nbo-preprocessing/msisdn_base/year=2025/month=2/day=1']
    correct_paths = []
    for int_path in interval_paths:
        if hdfs_client.exists(int_path):
           print("path exists")
           correct_paths.append(int_path)
    
    for filename in correct_paths:
       print(filename)


    # write data into file
    #hdfs_file_path = "user/op_user1/tmp"
    #current_day = datetime.now().strftime('%Y%m%d')
    #trigger_path = '{}/_SUCCESS_{}'.format(hdfs_file_path, str(current_day))
    #hdfs_client.write(trigger_path, data='', overwrite=True)
