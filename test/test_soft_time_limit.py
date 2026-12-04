import itertools
from time import time
from unittest import TestCase

import celery
from celery.events import Event
from celery.utils import uuid
from prometheus_client import REGISTRY

from celery_prometheus_exporter import (
    SOFT_TIME_LIMIT_EVENT, MonitorThread, get_event_name)


class TestSoftTimeLimitCounter(TestCase):
    hostname = 'worker1@testhost'

    def setUp(self):
        self.app = celery.Celery(broker='memory://', backend='cache+memory://')
        self.thread = MonitorThread(app=self.app)
        self._clock = itertools.count(1)

    def _count(self, name):
        return REGISTRY.get_sample_value(
            'celery_task_soft_time_limit_total', {'name': name}) or 0.0

    def _send(self, type_, uuid_, **fields):
        fields.setdefault('hostname', self.hostname)
        fields.setdefault('timestamp', time())
        fields.setdefault('local_received', time())
        fields.setdefault('clock', next(self._clock))
        fields.setdefault('utcoffset', 0)
        fields.setdefault('pid', 1)
        self.thread._process_event(Event(type_, uuid=uuid_, **fields))

    def test_event_type_is_outside_the_task_group(self):
        self.assertNotEqual('task', celery.events.group_from(SOFT_TIME_LIMIT_EVENT))

    def test_socketio_task_counts_under_the_same_label_as_tasks_by_name(self):
        task = 'channels.tasks.ChannelEvents'
        label = get_event_name(repr(('channels_read', {'a': 1}, 2, 3, 4, 5, 6)), task)
        before = self._count(label)

        self._send(SOFT_TIME_LIMIT_EVENT, uuid(), name=task, event='channels_read', user_id=1)

        self.assertEqual("'channels_read'", label)
        self.assertEqual(before + 1, self._count(label))

    def test_plain_task_counts_under_its_task_name(self):
        name = 'files.tasks.virus_scan'
        before = self._count(name)

        self._send(SOFT_TIME_LIMIT_EVENT, uuid(), name=name)

        self.assertEqual(before + 1, self._count(name))

    def test_each_event_increments_once(self):
        name = 'files.tasks.compute_hash'
        before = self._count(name)

        self._send(SOFT_TIME_LIMIT_EVENT, uuid(), name=name)
        self._send(SOFT_TIME_LIMIT_EVENT, uuid(), name=name)

        self.assertEqual(before + 2, self._count(name))

    def test_counts_without_a_received_record(self):
        # Exporter restarted while the task was running.
        task_id = uuid()
        name = 'files.tasks.reindex'
        before = self._count(name)

        self._send(SOFT_TIME_LIMIT_EVENT, task_id, name=name)

        self.assertNotIn(task_id, self.thread._state.tasks)
        self.assertEqual(before + 1, self._count(name))

    def test_event_without_name_is_dropped_not_raised(self):
        self._send(SOFT_TIME_LIMIT_EVENT, uuid())

    def test_does_not_touch_task_state_metrics(self):
        before = REGISTRY.get_sample_value('celery_tasks', {'state': 'SUCCESS'})

        self._send(SOFT_TIME_LIMIT_EVENT, uuid(), name='files.tasks.virus_scan')

        self.assertEqual(before, REGISTRY.get_sample_value('celery_tasks', {'state': 'SUCCESS'}))
        self.assertEqual({}, dict(self.thread._state.tasks))

    def test_unknown_task_subtype_still_raises(self):
        # Why the event cannot be named task-*: pins the exporter behaviour it avoids.
        with self.assertRaises(KeyError):
            self._send('task-soft-time-limit', uuid(), name='files.tasks.virus_scan')
