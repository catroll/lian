"""MQ producer wrapper for the optional ``lian2[mq]`` extra.

Port of the fixed lian MQ module: a daemon producer thread, bounded local
queue, AMQP heartbeat instead of business-queue heartbeat messages,
explicit shutdown, and reconnect/publish retries with backoff and
throttled logging.
"""

from __future__ import annotations

import logging
import queue
import threading
import time
from typing import Any

try:
    import pika
except ImportError as error:  # pragma: no cover - exercised without extras
    raise ImportError("install lian2[mq] to use lian2.extras.mq") from error

LOG = logging.getLogger(__name__)
AUTO_RECOVER = 60
UPDATE_INTERVAL = 10
DEFAULT_MAX_QUEUE_SIZE = 10000
DEFAULT_HEARTBEAT = 30


class MQQueueFull(Exception):
    """Raised when the local producer queue is full."""


class MQInstance:
    def __init__(
        self,
        connection_parameters: dict[str, Any],
        mq_queue: str,
        max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE,
        retry_interval: float = 1,
    ) -> None:
        """Create a producer for ``mq_queue``.

        Args:
            connection_parameters: arguments for pika.ConnectionParameters
            mq_queue: queue name
            max_queue_size: bound of the local message queue
            retry_interval: initial delay between publish retries, seconds
        """
        self.mq_conn_params = connection_parameters
        self.mq_queue = mq_queue
        self.max_queue_size = max_queue_size
        self.retry_interval = retry_interval
        self.message_queue: queue.Queue[str] = queue.Queue(maxsize=max_queue_size)
        self._thread: threading.Thread | None = None
        self._connection: Any = None
        self._channel: Any = None
        self._lock = threading.RLock()
        self._produce_sig = True
        self._last_error_log = 0.0

    def connect(self) -> None:
        with self._lock:
            if self._channel is not None and getattr(self._channel, "is_open", True):
                return
            if self._connection is not None or self._channel is not None:
                self._close_locked()
            LOG.info("connecting MQ server...")
            params = dict(self.mq_conn_params)
            params.setdefault("heartbeat", DEFAULT_HEARTBEAT)
            self._connection = pika.BlockingConnection(pika.ConnectionParameters(**params))
            self._channel = self._connection.channel()
            self._channel.queue_declare(queue=self.mq_queue, durable=True)
            LOG.info("MQ connected")

    def reconnect(self) -> None:
        with self._lock:
            self._close_locked()
            self.connect()

    def produce(self, msg_str: str) -> None:
        try:
            self.message_queue.put_nowait(msg_str)
        except queue.Full:
            raise MQQueueFull(f"local MQ queue is full ({self.max_queue_size})") from None
        with self._lock:
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(target=self._produce)
                self._thread.daemon = True
                self._thread.start()

    def _log_error(self, message: str, error: Any) -> None:
        now = time.time()
        if now - self._last_error_log >= 5:
            LOG.warning("%s: %s", message, error)
            self._last_error_log = now
        else:
            LOG.debug("%s: %s", message, error)

    def _publish(self, msg_str: str) -> None:
        delay = self.retry_interval
        while True:
            with self._lock:
                try:
                    if self._channel is None or not getattr(self._channel, "is_open", True):
                        self.connect()
                    self._channel.basic_publish(
                        exchange="",
                        routing_key=self.mq_queue,
                        body=msg_str,
                        properties=pika.BasicProperties(
                            delivery_mode=2,
                        ),
                    )
                    return
                except Exception as error:
                    self._log_error("MQ publish failed", error)
                    self._close_locked()
            time.sleep(delay)
            delay = min(delay * 2, 30)

    def _produce(self) -> None:
        while self._produce_sig or not self.message_queue.empty():
            try:
                msg_str = self.message_queue.get(timeout=0.1)
            except queue.Empty:
                continue
            self._publish(msg_str)

    def shut_down(self, timeout: float | None = None) -> bool:
        self._produce_sig = False
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout)
            if thread.is_alive():
                LOG.warning("MQ producer thread did not stop within %s seconds", timeout)
                return False
        self.close()
        return True

    def _close_locked(self) -> None:
        for attr in ("_channel", "_connection"):
            obj = getattr(self, attr)
            setattr(self, attr, None)
            if obj is not None:
                try:
                    if getattr(obj, "is_open", True):
                        obj.close()
                except Exception as error:
                    LOG.warning("MQ close failed: %s", error)

    def close(self) -> None:
        with self._lock:
            self._close_locked()
