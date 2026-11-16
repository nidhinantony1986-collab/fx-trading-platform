"""WebHDFS client for the single-DataNode Windows Docker lab."""
import json
import os
from pathlib import Path
from urllib.parse import quote, urlsplit, urlunsplit
from uuid import uuid4
import requests
def load_config():
    path = Path(__file__).with_name("hadoop_config.json")

    config = json.loads(
        path.read_text(encoding="utf-8-sig")
    )

    config["bootstrap_servers"] = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        config["bootstrap_servers"]
    )

    config["namenode_url"] = os.getenv(
        "HDFS_NAMENODE_URL",
        config["namenode_url"]
    )

    config["datanode_url"] = os.getenv(
        "HDFS_DATANODE_URL",
        config["datanode_url"]
    )
class HDFS:
    def __init__(self, config):
        self.config = config
        self.session = requests.Session()
        self.session.trust_env = False
    def request(self, method, path, operation, **params):
        url = self.config["namenode_url"].rstrip("/") + "/webhdfs/v1" + quote(path, safe="/")
        return self.session.request(method, url,
            params={"op": operation, "user.name": self.config["hdfs_user"], **params},
            allow_redirects=False, timeout=(5, 30))
    @staticmethod
    def check(response):
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f"HDFS HTTP {response.status_code}: {response.text[:300]}")
        return response
    def data_url(self, response):
        if response.status_code != 307:
            self.check(response)
            raise RuntimeError("Expected a WebHDFS DataNode redirect")
        source = urlsplit(response.headers["Location"])
        if source.scheme != "http" or source.hostname not in {"datanode", "localhost", "127.0.0.1"}:
            raise RuntimeError(f"Unexpected DataNode redirect: {source.hostname}")
        if not source.path.startswith("/webhdfs/v1/"):
            raise RuntimeError("Unexpected DataNode redirect path")
        target = urlsplit(self.config["datanode_url"])
        return urlunsplit((target.scheme, target.netloc, source.path, source.query, ""))
    def mkdir(self, path):
        result = self.check(self.request("PUT", path, "MKDIRS")).json()
        if not result.get("boolean"):
            raise RuntimeError(f"Could not create {path}")
    def list(self, path):
        return self.check(self.request("GET", path, "LISTSTATUS")).json()["FileStatuses"]["FileStatus"]
    def write(self, path, data):
        url = self.data_url(self.request("PUT", path, "CREATE", overwrite="false"))
        self.check(self.session.put(url, data=data, allow_redirects=False, timeout=(5, 30)))
    def read(self, path):
        url = self.data_url(self.request("GET", path, "OPEN"))
        return self.check(self.session.get(url, allow_redirects=False, timeout=(5, 30))).content
    def rename(self, source, destination):
        result = self.check(self.request("PUT", source, "RENAME", destination=destination)).json()
        if not result.get("boolean"):
            raise RuntimeError(f"HDFS rename failed: {source} -> {destination}")
    def close(self):
        self.session.close()

if __name__ == "__main__":
    config = load_config()
    client = HDFS(config)
    try:
        client.mkdir(config["hdfs_root"])
        path = config["hdfs_root"] + "/.probe-" + uuid4().hex
        client.write(path, b"Hadoop write/read works\n")
        assert client.read(path) == b"Hadoop write/read works\n"
        client.check(client.request("DELETE", path, "DELETE", recursive="false"))
        print("PASS: Python created a file in HDFS and read it back.")
    finally:
        client.close()