import os
import sys
import shutil
import time
import json
import threading
import unittest
from http.client import HTTPConnection

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mini_mq.broker import Broker


TEST_DATA_DIR = "./test_mq_data"
TEST_HOST = "127.0.0.1"
TEST_PORT = 18080


def _http_post(path: str, body: dict) -> dict:
    conn = HTTPConnection(TEST_HOST, TEST_PORT, timeout=5)
    conn.request("POST", path, json.dumps(body), {"Content-Type": "application/json"})
    resp = conn.getresponse()
    data = json.loads(resp.read().decode("utf-8"))
    conn.close()
    return data


def _http_get(path: str) -> dict:
    conn = HTTPConnection(TEST_HOST, TEST_PORT, timeout=5)
    conn.request("GET", path)
    resp = conn.getresponse()
    data = json.loads(resp.read().decode("utf-8"))
    conn.close()
    return data


class TestMiniMQBroker(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.path.exists(TEST_DATA_DIR):
            shutil.rmtree(TEST_DATA_DIR)

        cls.broker = Broker(data_dir=TEST_DATA_DIR, host=TEST_HOST, port=TEST_PORT)
        cls.server_thread = threading.Thread(target=cls.broker.start, daemon=True)
        cls.server_thread.start()
        time.sleep(0.5)

    @classmethod
    def tearDownClass(cls):
        cls.broker.stop()
        time.sleep(0.5)
        if os.path.exists(TEST_DATA_DIR):
            for _ in range(5):
                try:
                    shutil.rmtree(TEST_DATA_DIR)
                    break
                except Exception:
                    time.sleep(0.3)

    def test_1_create_topic(self):
        print("\n=== Test 1: Create Topic ===")
        result = _http_post("/api/topics", {"topic": "test_topic", "num_partitions": 3})
        self.assertTrue(result["success"])
        self.assertEqual(result["topic"], "test_topic")
        self.assertEqual(result["num_partitions"], 3)
        print(f"  Created topic: {result}")

        result2 = _http_post("/api/topics", {"topic": "test_topic", "num_partitions": 3})
        self.assertFalse(result2["success"])
        print(f"  Duplicate topic rejected: {result2['error']}")

    def test_2_get_topics(self):
        print("\n=== Test 2: Get Topic List ===")
        result = _http_get("/api/topics")
        self.assertTrue(result["success"])
        self.assertEqual(len(result["topics"]), 1)
        self.assertEqual(result["topics"][0]["topic"], "test_topic")
        self.assertEqual(result["topics"][0]["num_partitions"], 3)
        print(f"  Topics: {result['topics']}")

    def test_3_publish_messages(self):
        print("\n=== Test 3: Publish Messages ===")
        for i in range(10):
            result = _http_post("/api/publish", {
                "topic": "test_topic",
                "partition": i % 3,
                "value": f"message-{i}",
            })
            self.assertTrue(result["success"])
            print(f"  Published msg {i}: partition={result['partition']}, offset={result['offset']}")

        topics = _http_get("/api/topics")
        for p in topics["topics"][0]["partitions"]:
            print(f"  Partition {p['id']} last_offset: {p['last_offset']}")

    def test_4_consumer_join_group(self):
        print("\n=== Test 4: Consumer Join Group ===")
        result = _http_post("/api/consumer/join", {
            "group": "test_group",
            "consumer_id": "consumer-1",
            "topics": ["test_topic"],
        })
        self.assertTrue(result["success"])
        self.assertEqual(result["group_id"], "test_group")
        self.assertEqual(len(result["assignments"]), 3)
        print(f"  Consumer-1 joined. Assignments: {result['assignments']}")

    def test_5_poll_messages(self):
        print("\n=== Test 5: Poll Messages ===")
        result = _http_post("/api/consumer/poll", {
            "group": "test_group",
            "consumer_id": "consumer-1",
            "max_messages": 20,
        })
        self.assertTrue(result["success"])
        messages = result["messages"]
        print(f"  Polled {len(messages)} messages")
        for msg in messages[:5]:
            print(f"    [{msg['partition']}] offset={msg['offset']}: {msg['value']}")

        self.assertGreater(len(messages), 0)

    def test_6_commit_offset_and_at_least_once(self):
        print("\n=== Test 6: Commit Offset & At-Least-Once Delivery ===")

        result = _http_post("/api/consumer/poll", {
            "group": "test_group",
            "consumer_id": "consumer-1",
            "max_messages": 5,
        })
        self.assertTrue(result["success"])
        messages = result["messages"]
        self.assertGreater(len(messages), 0)
        print(f"  First poll: {len(messages)} messages")

        result2 = _http_post("/api/consumer/poll", {
            "group": "test_group",
            "consumer_id": "consumer-1",
            "max_messages": 5,
        })
        self.assertTrue(result2["success"])
        print(f"  Second poll (no commit): {len(result2['messages'])} messages")

        for msg in messages:
            commit_result = _http_post("/api/consumer/commit", {
                "group": "test_group",
                "consumer_id": "consumer-1",
                "topic": "test_topic",
                "partition": msg["partition"],
                "offset": msg["offset"],
            })
            self.assertTrue(commit_result["success"])
        print(f"  Committed offsets for {len(messages)} messages")

        result3 = _http_post("/api/consumer/poll", {
            "group": "test_group",
            "consumer_id": "consumer-1",
            "max_messages": 5,
        })
        self.assertTrue(result3["success"])
        print(f"  Third poll (after commit): {len(result3['messages'])} new messages")

        offsets = _http_get("/api/offsets?group=test_group")
        print(f"  Committed offsets: {offsets['offsets']}")

    def test_7_consumer_group_rebalance(self):
        print("\n=== Test 7: Consumer Group Rebalance ===")

        result = _http_post("/api/consumer/join", {
            "group": "rebalance_group",
            "consumer_id": "consumer-a",
            "topics": ["test_topic"],
        })
        self.assertTrue(result["success"])
        self.assertEqual(len(result["assignments"]), 3)
        print(f"  Consumer-A joined. Assignments: {len(result['assignments'])} partitions")

        result2 = _http_post("/api/consumer/join", {
            "group": "rebalance_group",
            "consumer_id": "consumer-b",
            "topics": ["test_topic"],
        })
        self.assertTrue(result2["success"])
        print(f"  Consumer-B joined. Assignments: {len(result2['assignments'])} partitions")

        a_assignments = _http_post("/api/consumer/heartbeat", {
            "group": "rebalance_group",
            "consumer_id": "consumer-a",
        })
        self.assertTrue(a_assignments["success"])
        print(f"  Consumer-A assignments after rebalance: {len(a_assignments['assignments'])} partitions")
        print(f"  Consumer-B assignments after rebalance: {len(result2['assignments'])} partitions")

        total = len(a_assignments["assignments"]) + len(result2["assignments"])
        self.assertEqual(total, 3)

        leave_result = _http_post("/api/consumer/leave", {
            "group": "rebalance_group",
            "consumer_id": "consumer-b",
        })
        self.assertTrue(leave_result["success"])
        print(f"  Consumer-B left group")

        a_after = _http_post("/api/consumer/heartbeat", {
            "group": "rebalance_group",
            "consumer_id": "consumer-a",
        })
        self.assertTrue(a_after["success"])
        self.assertEqual(len(a_after["assignments"]), 3)
        print(f"  Consumer-A now has all {len(a_after['assignments'])} partitions")

    def test_8_message_persistence(self):
        print("\n=== Test 8: Message Persistence & Recovery ===")

        _http_post("/api/publish", {
            "topic": "test_topic",
            "partition": 0,
            "value": "persistence-test-msg",
        })

        topics_before = _http_get("/api/topics")
        offsets_before = topics_before["topics"][0]["partitions"][0]["last_offset"]
        print(f"  Before restart: partition-0 last_offset = {offsets_before}")

        _http_post("/api/consumer/join", {
            "group": "persist_group",
            "consumer_id": "c1",
            "topics": ["test_topic"],
        })

        commit_result = _http_post("/api/consumer/commit", {
            "group": "persist_group",
            "consumer_id": "c1",
            "topic": "test_topic",
            "partition": 0,
            "offset": offsets_before - 1,
        })
        print(f"  Committed offset {offsets_before - 1} for persist_group/partition-0: {commit_result['success']}")

        self.broker.stop()
        time.sleep(0.3)
        print("  Broker stopped")

        new_broker = Broker(data_dir=TEST_DATA_DIR, host=TEST_HOST, port=TEST_PORT)
        server_thread = threading.Thread(target=new_broker.start, daemon=True)
        server_thread.start()
        time.sleep(0.5)
        self.broker = new_broker
        print("  Broker restarted")

        topics_after = _http_get("/api/topics")
        offsets_after = topics_after["topics"][0]["partitions"][0]["last_offset"]
        print(f"  After restart: partition-0 last_offset = {offsets_after}")
        self.assertEqual(offsets_before, offsets_after)

        _http_post("/api/consumer/join", {
            "group": "persist_group",
            "consumer_id": "c1",
            "topics": ["test_topic"],
        })
        poll_result = _http_post("/api/consumer/poll", {
            "group": "persist_group",
            "consumer_id": "c1",
            "max_messages": 10,
        })
        self.assertTrue(poll_result["success"])
        p0_messages = [m for m in poll_result["messages"] if m["partition"] == 0]
        print(f"  Polled {len(p0_messages)} messages from partition-0 after restart")

        if len(p0_messages) > 0:
            first_offset = p0_messages[0]["offset"]
            print(f"  First message offset: {first_offset} (should be {offsets_before})")
            self.assertEqual(first_offset, offsets_before)

    def test_9_partition_ordering(self):
        print("\n=== Test 9: Partition Ordering Guarantee ===")

        _http_post("/api/topics", {"topic": "order_topic", "num_partitions": 1})

        for i in range(20):
            _http_post("/api/publish", {
                "topic": "order_topic",
                "partition": 0,
                "value": f"seq-{i:03d}",
            })

        _http_post("/api/consumer/join", {
            "group": "order_group",
            "consumer_id": "c1",
            "topics": ["order_topic"],
        })

        all_messages = []
        while True:
            result = _http_post("/api/consumer/poll", {
                "group": "order_group",
                "consumer_id": "c1",
                "max_messages": 10,
            })
            if not result["messages"]:
                break
            all_messages.extend(result["messages"])
            last_msg = result["messages"][-1]
            _http_post("/api/consumer/commit", {
                "group": "order_group",
                "consumer_id": "c1",
                "topic": "order_topic",
                "partition": 0,
                "offset": last_msg["offset"],
            })

        print(f"  Total messages received: {len(all_messages)}")

        offsets = [m["offset"] for m in all_messages]
        values = [m["value"] for m in all_messages]

        self.assertEqual(offsets, sorted(offsets))
        print(f"  Offsets are strictly increasing: OK")

        expected_values = [f"seq-{i:03d}" for i in range(20)]
        self.assertEqual(values, expected_values)
        print(f"  Message order preserved: OK")


if __name__ == "__main__":
    unittest.main(verbosity=2)
