from __future__ import absolute_import

import errno
import unittest
from collections import Counter, deque

try:
    from unittest.mock import Mock, patch
except ImportError:
    from mock import Mock, patch

from celery.concurrency.asynpool import ACK, AsynPool, SCHED_STRATEGY_PREFETCH


class WriteHandlerState(object):
    _create_payload = AsynPool._create_payload
    _create_write_handlers = AsynPool._create_write_handlers

    def __init__(self):
        self._fileno_to_inq = {}
        self._fileno_to_synq = {}
        self.outbound_buffer = deque()
        self._all_inqueues = set()
        self._active_writes = set()
        self._active_writers = set()
        self._busy_workers = set()
        self._cache = {}
        self.write_stats = Counter()
        self.sched_strategy = SCHED_STRATEGY_PREFETCH


class WriteTerminationTests(unittest.TestCase):
    def setUp(self):
        self.pool = WriteHandlerState()
        self.hub = Mock()
        self.pool._create_write_handlers(self.hub)

    def check_exhausted_retries(self, writing_body):
        fd = 17
        proc = Mock(index=0)
        proc._is_alive.return_value = True
        unavailable = IOError(errno.EAGAIN, "temporarily unavailable")
        if writing_body:
            proc.send_job_offset.side_effect = [4] + [unavailable] * 101
        else:
            proc.send_job_offset.side_effect = unavailable
        job = Mock()
        job._payload = (b"head", b"body", 4)
        job._accepted = False
        job._terminated = None
        job.correlation_id = "retry-exhaustion-regression"
        self.pool._fileno_to_inq[fd] = proc
        self.pool._all_inqueues.add(fd)
        self.pool.outbound_buffer.append(job)

        with patch("celery.concurrency.asynpool.error"):
            self.hub.consolidate_callback([fd])
            writer = self.hub.add_writer.call_args[0][1]
            self.assertIn(writer, self.pool._active_writers)
            self.assertIn(fd, self.pool._active_writes)
            # Scheduling already consumed the first of 100 retry yields.
            self.assertEqual(list(writer), [None] * 99)

        expected_sends = 102 if writing_body else 101
        self.assertEqual(proc.send_job_offset.call_count, expected_sends)
        proc.terminate.assert_called_once_with()
        self.hub.remove.assert_called_with(fd)
        self.assertEqual(list(self.pool.outbound_buffer), [job])
        self.assertIs(job._write_to, proc)
        self.assertEqual(self.pool.write_stats[proc.index], 1)
        self.assertEqual(self.pool._active_writes, set())
        self.assertEqual(self.pool._active_writers, set())

    def test_header_retries_end_and_release_writer(self):
        self.check_exhausted_retries(writing_body=False)

    def test_body_retries_end_and_release_writer(self):
        self.check_exhausted_retries(writing_body=True)

    def test_ack_after_worker_exit_releases_writer(self):
        fd = 18
        self.pool.send_ack(ACK, 123, "job", fd)
        writer = self.hub.add_writer.call_args[0][1]
        self.assertIn(writer, self.pool._active_writers)
        self.assertIn(fd, self.pool._active_writes)
        self.assertEqual(list(writer), [])
        self.assertEqual(self.pool._active_writes, set())
        self.assertEqual(self.pool._active_writers, set())
