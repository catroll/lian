# -*- coding: utf-8 -*-

import logging
import threading
import time

import pika
from six.moves import queue

LOG = logging.getLogger(__name__)

AUTO_RECOVER = 60
UPDATE_INTERVAL = 10
DEFAULT_MAX_QUEUE_SIZE = 10000
DEFAULT_HEARTBEAT = 30


class MQQueueFull(Exception):
    pass


class MQInstance(object):
    def __init__(self, connection_parameters, mq_queue, max_queue_size=DEFAULT_MAX_QUEUE_SIZE, retry_interval=1):
        """init

        Args:
            connection_parameters: host port
            mq_queue: str, MQ queue name
            max_queue_size: bound of the local message queue
            retry_interval: initial delay between publish retries, seconds
        """
        self.mq_conn_params = connection_parameters
        self.mq_queue = mq_queue
        self.max_queue_size = max_queue_size
        self.retry_interval = retry_interval
        self.message_queue = queue.Queue(maxsize=max_queue_size)
        self._thread = None
        self._connection = None
        self._channel = None
        self._lock = threading.RLock()
        self._produce_sig = True
        self._last_error_log = 0.0

    def connect(self):
        with self._lock:
            if self._channel is not None and getattr(self._channel, 'is_open', True):
                return
            if self._connection is not None or self._channel is not None:
                self._close_locked()
            LOG.info("connecting MQ server...")
            params = dict(self.mq_conn_params)
            params.setdefault('heartbeat', DEFAULT_HEARTBEAT)
            self._connection = pika.BlockingConnection(pika.ConnectionParameters(**params))
            self._channel = self._connection.channel()
            self._channel.queue_declare(queue=self.mq_queue, durable=True)
            LOG.info("MQ connected")

    def reconnect(self):
        with self._lock:
            self._close_locked()
            self.connect()

    def produce(self, msg_str):
        try:
            self.message_queue.put_nowait(msg_str)
        except queue.Full:
            raise MQQueueFull('local MQ queue is full (%s)' % self.max_queue_size)
        with self._lock:
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(target=self._produce)
                self._thread.daemon = True
                self._thread.start()

    def _log_error(self, message, error):
        now = time.time()
        if now - self._last_error_log >= 5:
            LOG.warning('%s: %s', message, error)
            self._last_error_log = now
        else:
            LOG.debug('%s: %s', message, error)

    def _publish(self, msg_str):
        delay = self.retry_interval
        while True:
            with self._lock:
                try:
                    if self._channel is None or not getattr(self._channel, 'is_open', True):
                        self.connect()
                    self._channel.basic_publish(
                        exchange='',
                        routing_key=self.mq_queue,
                        body=msg_str,
                        properties=pika.BasicProperties(
                            delivery_mode=2,
                        ),
                    )
                    return
                except Exception as error:
                    self._log_error('MQ publish failed', error)
                    self._close_locked()
            time.sleep(delay)
            delay = min(delay * 2, 30)

    def _produce(self):
        while self._produce_sig or not self.message_queue.empty():
            try:
                msg_str = self.message_queue.get(timeout=0.1)
            except queue.Empty:
                continue
            self._publish(msg_str)

    def shut_down(self, timeout=None):
        self._produce_sig = False
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout)
            if thread.is_alive():
                LOG.warning('MQ producer thread did not stop within %s seconds', timeout)
                return False
        self.close()
        return True

    def _close_locked(self):
        for attr in ('_channel', '_connection'):
            obj = getattr(self, attr)
            setattr(self, attr, None)
            if obj is not None:
                try:
                    if getattr(obj, 'is_open', True):
                        obj.close()
                except Exception as error:
                    LOG.warning('MQ close failed: %s', error)

    def close(self):
        with self._lock:
            self._close_locked()
