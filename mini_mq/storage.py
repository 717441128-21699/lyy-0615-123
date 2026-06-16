import os
import struct
import json
import threading
from typing import List, Tuple, Optional


LOG_EXT = ".log"
INDEX_EXT = ".index"
MAX_SEGMENT_SIZE = 10 * 1024 * 1024


class LogSegment:
    def __init__(self, base_offset: int, log_path: str, index_path: str):
        self.base_offset = base_offset
        self.log_path = log_path
        self.index_path = index_path
        self._log_file = open(log_path, "ab")
        self._index_file = open(index_path, "ab")
        self._index_entries: List[Tuple[int, int]] = []
        self._load_index()

    def _load_index(self):
        if os.path.exists(self.index_path):
            with open(self.index_path, "rb") as f:
                data = f.read()
            entry_size = 16
            for i in range(0, len(data), entry_size):
                if i + entry_size > len(data):
                    break
                rel_offset = struct.unpack_from(">Q", data, i)[0]
                position = struct.unpack_from(">Q", data, i + 8)[0]
                abs_offset = self.base_offset + rel_offset
                self._index_entries.append((abs_offset, position))

    def append(self, offset: int, message: bytes) -> bool:
        position = self._log_file.tell()
        size = len(message)
        size_bytes = struct.pack(">I", size)
        self._log_file.write(size_bytes + message)
        self._log_file.flush()
        os.fsync(self._log_file.fileno())

        rel_offset = offset - self.base_offset
        index_entry = struct.pack(">QQ", rel_offset, position)
        self._index_file.write(index_entry)
        self._index_file.flush()
        os.fsync(self._index_file.fileno())

        self._index_entries.append((offset, position))

        current_size = self._log_file.tell()
        return current_size >= MAX_SEGMENT_SIZE

    def read(self, offset: int) -> Optional[bytes]:
        if not self._index_entries:
            return None
        if offset < self._index_entries[0][0]:
            return None
        if offset > self._index_entries[-1][0]:
            return None

        lo, hi = 0, len(self._index_entries) - 1
        while lo <= hi:
            mid = (lo + hi) // 2
            if self._index_entries[mid][0] == offset:
                pos = self._index_entries[mid][1]
                with open(self.log_path, "rb") as f:
                    f.seek(pos)
                    size_bytes = f.read(4)
                    size = struct.unpack(">I", size_bytes)[0]
                    return f.read(size)
            elif self._index_entries[mid][0] < offset:
                lo = mid + 1
            else:
                hi = mid - 1
        return None

    def last_offset(self) -> Optional[int]:
        if self._index_entries:
            return self._index_entries[-1][0]
        return None

    def size(self) -> int:
        return self._log_file.tell()

    def close(self):
        self._log_file.close()
        self._index_file.close()


class PartitionLog:
    def __init__(self, log_dir: str):
        self.log_dir = log_dir
        self._segments: List[LogSegment] = []
        self._lock = threading.Lock()
        self._next_offset = 0
        os.makedirs(log_dir, exist_ok=True)
        self._load_segments()

    def _load_segments(self):
        if not os.path.exists(self.log_dir):
            return
        files = os.listdir(self.log_dir)
        log_files = sorted([f for f in files if f.endswith(LOG_EXT)])
        for log_file in log_files:
            base_offset = int(log_file.replace(LOG_EXT, ""))
            log_path = os.path.join(self.log_dir, log_file)
            index_path = os.path.join(self.log_dir, log_file.replace(LOG_EXT, INDEX_EXT))
            segment = LogSegment(base_offset, log_path, index_path)
            self._segments.append(segment)
            last_offset = segment.last_offset()
            if last_offset is not None:
                self._next_offset = last_offset + 1

    def append(self, message: bytes) -> int:
        with self._lock:
            if not self._segments:
                self._create_new_segment(0)

            current_segment = self._segments[-1]
            offset = self._next_offset
            is_full = current_segment.append(offset, message)
            self._next_offset = offset + 1

            if is_full:
                self._create_new_segment(self._next_offset)

            return offset

    def _create_new_segment(self, base_offset: int):
        log_path = os.path.join(self.log_dir, f"{base_offset:020d}{LOG_EXT}")
        index_path = os.path.join(self.log_dir, f"{base_offset:020d}{INDEX_EXT}")
        segment = LogSegment(base_offset, log_path, index_path)
        self._segments.append(segment)

    def _read_unlocked(self, offset: int) -> Optional[bytes]:
        for segment in reversed(self._segments):
            if segment.base_offset <= offset:
                return segment.read(offset)
        return None

    def read(self, offset: int) -> Optional[bytes]:
        with self._lock:
            return self._read_unlocked(offset)

    def read_batch(self, start_offset: int, max_count: int = 100) -> List[Tuple[int, bytes]]:
        result = []
        with self._lock:
            offset = start_offset
            for _ in range(max_count):
                msg = self._read_unlocked(offset)
                if msg is None:
                    break
                result.append((offset, msg))
                offset += 1
        return result

    def last_offset(self) -> int:
        with self._lock:
            return self._next_offset - 1 if self._next_offset > 0 else -1

    def close(self):
        with self._lock:
            for seg in self._segments:
                seg.close()


class OffsetStore:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.offset_file = os.path.join(data_dir, "consumer_offsets.json")
        self._offsets: dict = {}
        self._lock = threading.Lock()
        os.makedirs(data_dir, exist_ok=True)
        self._load()

    def _load(self):
        if os.path.exists(self.offset_file):
            with open(self.offset_file, "r") as f:
                self._offsets = json.load(f)

    def _save(self):
        tmp_file = self.offset_file + ".tmp"
        with open(tmp_file, "w") as f:
            json.dump(self._offsets, f, indent=2)
        os.replace(tmp_file, self.offset_file)

    def commit(self, group: str, topic: str, partition: int, offset: int):
        with self._lock:
            key = f"{group}:{topic}:{partition}"
            self._offsets[key] = offset
            self._save()

    def get(self, group: str, topic: str, partition: int) -> Optional[int]:
        with self._lock:
            key = f"{group}:{topic}:{partition}"
            return self._offsets.get(key)

    def get_all_for_group(self, group: str) -> dict:
        result = {}
        with self._lock:
            for key, offset in self._offsets.items():
                parts = key.split(":")
                if parts[0] == group:
                    topic = parts[1]
                    partition = int(parts[2])
                    if topic not in result:
                        result[topic] = {}
                    result[topic][partition] = offset
        return result
