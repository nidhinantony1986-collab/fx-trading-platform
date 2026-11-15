import json
from pathlib import Path
from urllib.parse import quote,urlsplit, urlunsplit
from uuid import uuid4
import requests

def load_config():
    config_path = Path(__file__).with_name("hadoop_config.json")
    return json.loads(config_path.read_text(encoding="utf-8"))

class HDFS:
    def _init_(self, config):
        self.config = config
        self.session = requests.Session()
        self.session.trust_env = False

    def mkdir(self, path):
        result=self.check(self.request("PUT",path,"MKDIRS")).json()
        if not result.get("boolean"):
            raise RuntimeError(f"Could not create {path}")

    def write(self, path, data):
        result=self.check(self.request("PUT",path,"CREATE",overwrite="false")).json()
        if not result.get("boolean"):
            raise RuntimeError(f"Could not create {path}")

    def request(self,method,path,operation,**params):
        url=self.config["namenode_url"].rstrip("/") + "/webhdfs/v1" + quote(path,safe="/")
        return self.session.request(method,url,params=
                                    {"op":operation,
                                     "user.name":self.config["hdfs_user"],
                                     **params},
                                     allow_redirects=False,
                                     timeout=(5,30))


    def read(self,path):
        url=self.check(self.request("GET",path,"OPEN"))
        if not result.get("boolean"):
            raise self.check(self.session.get(url,allow_redirects=False,timeouts=(5,30))).content
    @staticmethod
    def check(self, response):
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f"HDFS HTTP {response.status_code}: {response.text[:300]}")
        return response    
        
    




if __name__ == "__main__":
    config=load_config()
    client= HDFS(config)
    try:
        client.mkdir(config["hdfs_root"])
        path = config["hdfs_root"] + "/.probe-" + uuid4().hex
        client.write(path, b"Hadoop write/read works\n")
        assert client.read(path) == b"Hadoop write/read works\n"
    finally:
        client.close()


