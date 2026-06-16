import time
import threading
from typing import Dict, List, Optional, Tuple
from .topic_manager import TopicManager
from .storage import OffsetStore


HEARTBEAT_TIMEOUT = 30


class ConsumerGroup:
    def __init__(self, group_id: str, topic_manager: TopicManager, offset_store: OffsetStore):
        self.group_id = group_id
        self.topic_manager = topic_manager
        self.offset_store = offset_store
        self._consumers: Dict[str, dict] = {}
        self._assignments: Dict[str, List[Tuple[str, int]]] = {}
        self._lock = threading.Lock()
        self._generation = 0

    def join(self, consumer_id: str, topics: List[str]) -> dict:
        with self._lock:
            self._consumers[consumer_id] = {
                "consumer_id": consumer_id,
                "topics": topics,
                "last_heartbeat": time.time(),
            }
            self._do_rebalance()
            return {
                "success": True,
                "group_id": self.group_id,
                "consumer_id": consumer_id,
                "generation": self._generation,
                "assignments": self._assignments.get(consumer_id, []),
            }

    def leave(self, consumer_id: str) -> dict:
        with self._lock:
            if consumer_id not in self._consumers:
                return {"success": False, "error": "Consumer not found"}
            del self._consumers[consumer_id]
            if consumer_id in self._assignments:
                del self._assignments[consumer_id]
            self._do_rebalance()
            return {"success": True}

    def heartbeat(self, consumer_id: str) -> dict:
        with self._lock:
            if consumer_id not in self._consumers:
                return {"success": False, "error": "Consumer not found"}
            self._consumers[consumer_id]["last_heartbeat"] = time.time()
            return {
                "success": True,
                "generation": self._generation,
                "assignments": self._assignments.get(consumer_id, []),
            }

    def check_dead_consumers(self) -> bool:
        with self._lock:
            now = time.time()
            dead_consumers = []
            for cid, info in self._consumers.items():
                if now - info["last_heartbeat"] > HEARTBEAT_TIMEOUT:
                    dead_consumers.append(cid)
            if dead_consumers:
                for cid in dead_consumers:
                    del self._consumers[cid]
                    if cid in self._assignments:
                        del self._assignments[cid]
                self._do_rebalance()
                return True
            return False

    def _do_rebalance(self):
        self._generation += 1
        self._assignments = {}

        topic_consumers: Dict[str, List[str]] = {}
        for cid, info in self._consumers.items():
            for topic in info["topics"]:
                if topic not in topic_consumers:
                    topic_consumers[topic] = []
                topic_consumers[topic].append(cid)

        for topic, consumers in topic_consumers.items():
            if not self.topic_manager.topic_exists(topic):
                continue
            num_partitions = self.topic_manager.get_partition_count(topic)
            if num_partitions is None:
                continue

            consumers_sorted = sorted(consumers)
            num_consumers = len(consumers_sorted)

            for i, cid in enumerate(consumers_sorted):
                if cid not in self._assignments:
                    self._assignments[cid] = []

                partitions_per_consumer = num_partitions // num_consumers
                remainder = num_partitions % num_consumers

                start = i * partitions_per_consumer + min(i, remainder)
                end = start + partitions_per_consumer + (1 if i < remainder else 0)

                for p in range(start, end):
                    self._assignments[cid].append((topic, p))

    def get_assignments(self, consumer_id: str) -> Optional[List[Tuple[str, int]]]:
        with self._lock:
            if consumer_id not in self._consumers:
                return None
            return self._assignments.get(consumer_id, [])

    def is_consumer_alive(self, consumer_id: str) -> bool:
        with self._lock:
            return consumer_id in self._consumers

    def poll(self, consumer_id: str, max_messages: int = 10) -> dict:
        with self._lock:
            if consumer_id not in self._consumers:
                return {"success": False, "error": "Consumer not found"}

            assignments = self._assignments.get(consumer_id, [])
            result_messages = []

            for topic, partition in assignments:
                committed_offset = self.offset_store.get(self.group_id, topic, partition)
                start_offset = 0 if committed_offset is None else committed_offset + 1

                log = self.topic_manager.get_partition_log(topic, partition)
                if log is None:
                    continue

                batch = log.read_batch(start_offset, max_count=max_messages)
                for offset, msg_bytes in batch:
                    result_messages.append({
                        "topic": topic,
                        "partition": partition,
                        "offset": offset,
                        "value": msg_bytes.decode("utf-8"),
                    })
                    if len(result_messages) >= max_messages:
                        break
                if len(result_messages) >= max_messages:
                    break

            return {
                "success": True,
                "messages": result_messages,
                "generation": self._generation,
            }

    def commit_offset(self, consumer_id: str, topic: str, partition: int, offset: int) -> dict:
        with self._lock:
            if consumer_id not in self._consumers:
                return {"success": False, "error": "Consumer not found"}

            assignments = self._assignments.get(consumer_id, [])
            assigned = False
            for t, p in assignments:
                if t == topic and p == partition:
                    assigned = True
                    break
            if not assigned:
                return {"success": False, "error": "Partition not assigned to this consumer"}

            self.offset_store.commit(self.group_id, topic, partition, offset)
            return {"success": True}

    def get_consumer_info(self) -> dict:
        with self._lock:
            consumers = []
            for cid, info in self._consumers.items():
                consumers.append({
                    "consumer_id": cid,
                    "topics": info["topics"],
                    "assignments": [
                        {"topic": t, "partition": p}
                        for t, p in self._assignments.get(cid, [])
                    ],
                })
            return {
                "group_id": self.group_id,
                "generation": self._generation,
                "consumers": consumers,
            }


class ConsumerGroupManager:
    def __init__(self, topic_manager: TopicManager, offset_store: OffsetStore):
        self.topic_manager = topic_manager
        self.offset_store = offset_store
        self._groups: Dict[str, ConsumerGroup] = {}
        self._lock = threading.Lock()
        self._start_heartbeat_checker()

    def _start_heartbeat_checker(self):
        def checker():
            while True:
                try:
                    time.sleep(5)
                    with self._lock:
                        for group in self._groups.values():
                            group.check_dead_consumers()
                except Exception:
                    pass

        t = threading.Thread(target=checker, daemon=True)
        t.start()

    def get_or_create_group(self, group_id: str) -> ConsumerGroup:
        with self._lock:
            if group_id not in self._groups:
                self._groups[group_id] = ConsumerGroup(
                    group_id, self.topic_manager, self.offset_store
                )
            return self._groups[group_id]

    def get_all_groups(self) -> List[dict]:
        with self._lock:
            return [g.get_consumer_info() for g in self._groups.values()]

    def join_group(self, group_id: str, consumer_id: str, topics: List[str]) -> dict:
        group = self.get_or_create_group(group_id)
        return group.join(consumer_id, topics)

    def leave_group(self, group_id: str, consumer_id: str) -> dict:
        with self._lock:
            if group_id not in self._groups:
                return {"success": False, "error": "Group not found"}
            return self._groups[group_id].leave(consumer_id)

    def heartbeat(self, group_id: str, consumer_id: str) -> dict:
        with self._lock:
            if group_id not in self._groups:
                return {"success": False, "error": "Group not found"}
            return self._groups[group_id].heartbeat(consumer_id)

    def poll(self, group_id: str, consumer_id: str, max_messages: int = 10) -> dict:
        with self._lock:
            if group_id not in self._groups:
                return {"success": False, "error": "Group not found"}
            return self._groups[group_id].poll(consumer_id, max_messages)

    def commit_offset(self, group_id: str, consumer_id: str, topic: str, partition: int, offset: int) -> dict:
        with self._lock:
            if group_id not in self._groups:
                return {"success": False, "error": "Group not found"}
            return self._groups[group_id].commit_offset(consumer_id, topic, partition, offset)
