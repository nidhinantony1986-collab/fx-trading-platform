"""Independently read the archived JSON Lines back from HDFS."""
from decimal import Decimal
import json
from HDFS_CLIENT import HDFS, load_config


def files(client, root):
    for entry in client.list(root):
        path = root.rstrip("/") + "/" + entry["pathSuffix"]
        if entry["type"] == "DIRECTORY":
            yield from files(client, path)
        elif entry["pathSuffix"].endswith(".jsonl"):
            yield path


if __name__ == "__main__":
    config = load_config()
    client = HDFS(config)
    count = 0
    try:
        client.mkdir(config["hdfs_root"])
        for path in files(client, config["hdfs_root"]):
            for line in client.read(path).decode("utf-8").splitlines():
                record = json.loads(line, parse_float=Decimal)
                count += 1
                if count <= 5:
                    print(f"partition={record['partition']} offset={record['offset']} quote={record['quote']}")
        print(f"Total archived Kafka records: {count}")
    finally:
        client.close()