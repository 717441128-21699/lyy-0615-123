import os
import json
import threading
from typing import Dict, List, Optional
from .storage import PartitionLog


class TopicManager:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.meta_file = os.path.join(data_dir, "topics_meta.json")
        self._topics: Dict[str, Dict] = {}
        self._partitions: Dict[str, Dict[int, PartitionLog]] = {}
        self._lock = threading.Lock()
        os.makedirs(data_dir, exist_ok=True)
        self._load_meta()

    def _load_meta(self):
        if os.path.exists(self.meta_file):
            with open(self.meta_file, "r") as f:
                self._topics = json.load(f)
            for topic, meta in self._topics.items():
                self._partitions[topic] = {}
                num_partitions = meta["num_partitions"]
                for p in range(num_partitions):
                    partition_dir = os.path.join(self.data_dir, "topics", topic, f"partition-{p}")
                    self._partitions[topic][p] = PartitionLog(partition_dir)

    def _save_meta(self):
        tmp_file = self.meta_file + ".tmp"
        with open(tmp_file, "w") as f:
            json.dump(self._topics, f, indent=2)
        os.replace(tmp_file, self.meta_file)

    def create_topic(self, topic: str, num_partitions: int = 3) -> bool:
        with self._lock:
            if topic in self._topics:
                return False
            self._topics[topic] = {
                "num_partitions": num_partitions,
            }
            self._partitions[topic] = {}
            for p in range(num_partitions):
                partition_dir = os.path.join(self.data_dir, "topics", topic, f"partition-{p}")
                self._partitions[topic][p] = PartitionLog(partition_dir)
            self._save_meta()
            return True

    def get_partition_count(self, topic: str) -> Optional[int]:
        with self._lock:
            if topic not in self._topics:
                return None
            return self._topics[topic]["num_partitions"]

    def get_partition_log(self, topic: str, partition: int) -> Optional[PartitionLog]:
        with self._lock:
            if topic not in self._partitions:
                return None
            return self._partitions[topic].get(partition)

    def publish(self, topic: str, partition: Optional[int], message: bytes) -> dict:
        with self._lock:
            if topic not in self._partitions:
                return {"success": False, "error": "Topic not found"}

            num_partitions = self._topics[topic]["num_partitions"]
            if partition is None:
                partition = 0
            if partition < 0 or partition >= num_partitions:
                return {"success": False, "error": "Invalid partition"}

            log = self._partitions[topic][partition]
            offset = log.append(message)
            return {
                "success": True,
                "topic": topic,
                "partition": partition,
                "offset": offset,
            }

    def get_topic_list(self) -> List[dict]:
        with self._lock:
            result = []
            for topic, meta in self._topics.items():
                partitions = []
                for p in range(meta["num_partitions"]):
                    log = self._partitions[topic][p]
                    partitions.append({
                        "id": p,
                        "last_offset": log.last_offset(),
                    })
                result.append({
                    "topic": topic,
                    "num_partitions": meta["num_partitions"],
                    "partitions": partitions,
                })
            return result

    def topic_exists(self, topic: str) -> bool:
        with self._lock:
            return topic in self._topics

    def close(self):
        with self._lock:
            for topic in self._partitions:
                for p in self._partitions[topic]:
                    self._partitions[topic][p].close()
