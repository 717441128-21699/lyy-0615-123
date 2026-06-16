import json
import os
import socket
import socketserver
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from .topic_manager import TopicManager
from .consumer_group import ConsumerGroupManager
from .storage import OffsetStore


class ThreadingHTTPServer(socketserver.ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class Broker:
    def __init__(self, data_dir: str = "./mq_data", host: str = "127.0.0.1", port: int = 8080):
        self.data_dir = data_dir
        self.host = host
        self.port = port
        self.topic_manager = TopicManager(data_dir)
        self.offset_store = OffsetStore(data_dir)
        self.consumer_group_manager = ConsumerGroupManager(
            self.topic_manager, self.offset_store
        )
        self._server = None

    def start(self):
        broker = self

        class MQHandler(BaseHTTPRequestHandler):
            def _send_json(self, status_code: int, data: dict):
                self.send_response(status_code)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(data, indent=2).encode("utf-8"))

            def _read_body(self) -> dict:
                content_length = int(self.headers.get("Content-Length", 0))
                if content_length > 0:
                    body = self.rfile.read(content_length)
                    return json.loads(body.decode("utf-8"))
                return {}

            def do_GET(self):
                parsed = urlparse(self.path)
                path = parsed.path

                if path == "/api/topics":
                    topics = broker.topic_manager.get_topic_list()
                    self._send_json(200, {"success": True, "topics": topics})

                elif path == "/api/consumer-groups":
                    groups = broker.consumer_group_manager.get_all_groups()
                    self._send_json(200, {"success": True, "groups": groups})

                elif path == "/api/offsets":
                    query = parse_qs(parsed.query)
                    group = query.get("group", [None])[0]
                    if group:
                        offsets = broker.offset_store.get_all_for_group(group)
                        self._send_json(200, {"success": True, "group": group, "offsets": offsets})
                    else:
                        self._send_json(400, {"success": False, "error": "Missing group parameter"})

                else:
                    self._send_json(404, {"success": False, "error": "Not found"})

            def do_POST(self):
                parsed = urlparse(self.path)
                path = parsed.path
                body = self._read_body()

                if path == "/api/topics":
                    topic = body.get("topic")
                    num_partitions = body.get("num_partitions", 3)
                    if not topic:
                        self._send_json(400, {"success": False, "error": "Missing topic"})
                        return
                    ok = broker.topic_manager.create_topic(topic, num_partitions)
                    if ok:
                        self._send_json(200, {"success": True, "topic": topic, "num_partitions": num_partitions})
                    else:
                        self._send_json(409, {"success": False, "error": "Topic already exists"})

                elif path == "/api/publish":
                    topic = body.get("topic")
                    partition = body.get("partition")
                    value = body.get("value")
                    if not topic or value is None:
                        self._send_json(400, {"success": False, "error": "Missing topic or value"})
                        return
                    message = value.encode("utf-8") if isinstance(value, str) else str(value).encode("utf-8")
                    result = broker.topic_manager.publish(topic, partition, message)
                    if result["success"]:
                        self._send_json(200, result)
                    else:
                        self._send_json(400, result)

                elif path == "/api/consumer/join":
                    group = body.get("group")
                    consumer_id = body.get("consumer_id")
                    topics = body.get("topics", [])
                    if not group or not consumer_id or not topics:
                        self._send_json(400, {"success": False, "error": "Missing group, consumer_id, or topics"})
                        return
                    result = broker.consumer_group_manager.join_group(group, consumer_id, topics)
                    if result["success"]:
                        self._send_json(200, result)
                    else:
                        self._send_json(400, result)

                elif path == "/api/consumer/heartbeat":
                    group = body.get("group")
                    consumer_id = body.get("consumer_id")
                    if not group or not consumer_id:
                        self._send_json(400, {"success": False, "error": "Missing group or consumer_id"})
                        return
                    result = broker.consumer_group_manager.heartbeat(group, consumer_id)
                    if result["success"]:
                        self._send_json(200, result)
                    else:
                        self._send_json(400, result)

                elif path == "/api/consumer/poll":
                    group = body.get("group")
                    consumer_id = body.get("consumer_id")
                    max_messages = body.get("max_messages", 10)
                    if not group or not consumer_id:
                        self._send_json(400, {"success": False, "error": "Missing group or consumer_id"})
                        return
                    result = broker.consumer_group_manager.poll(group, consumer_id, max_messages)
                    if result["success"]:
                        self._send_json(200, result)
                    else:
                        self._send_json(400, result)

                elif path == "/api/consumer/commit":
                    group = body.get("group")
                    consumer_id = body.get("consumer_id")
                    topic = body.get("topic")
                    partition = body.get("partition")
                    offset = body.get("offset")
                    if not group or not consumer_id or topic is None or partition is None or offset is None:
                        self._send_json(400, {"success": False, "error": "Missing required parameters"})
                        return
                    result = broker.consumer_group_manager.commit_offset(group, consumer_id, topic, partition, offset)
                    if result["success"]:
                        self._send_json(200, result)
                    else:
                        self._send_json(400, result)

                elif path == "/api/consumer/leave":
                    group = body.get("group")
                    consumer_id = body.get("consumer_id")
                    if not group or not consumer_id:
                        self._send_json(400, {"success": False, "error": "Missing group or consumer_id"})
                        return
                    result = broker.consumer_group_manager.leave_group(group, consumer_id)
                    if result["success"]:
                        self._send_json(200, result)
                    else:
                        self._send_json(400, result)

                else:
                    self._send_json(404, {"success": False, "error": "Not found"})

            def log_message(self, format, *args):
                pass

        self._server = ThreadingHTTPServer((self.host, self.port), MQHandler)
        print(f"Broker started on {self.host}:{self.port}")
        print(f"Data directory: {os.path.abspath(self.data_dir)}")
        self._server.serve_forever()

    def stop(self):
        if self._server:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self.topic_manager:
            self.topic_manager.close()
            self.topic_manager = None
