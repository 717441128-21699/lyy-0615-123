import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mini_mq.broker import Broker


def main():
    data_dir = os.environ.get("MQ_DATA_DIR", "./mq_data")
    host = os.environ.get("MQ_HOST", "127.0.0.1")
    port = int(os.environ.get("MQ_PORT", "8080"))

    broker = Broker(data_dir=data_dir, host=host, port=port)
    try:
        broker.start()
    except KeyboardInterrupt:
        print("\nShutting down...")
        broker.stop()


if __name__ == "__main__":
    main()
