"""Regression tests for the modernization bug fixes."""
import pytest
from unittest.mock import MagicMock

from botocore import exceptions
from garcon import activity, event, utils


def test_non_throttle_error_missing_error_key():
    exc = exceptions.ClientError({}, 'op')
    assert utils.non_throttle_error(exc) is True


def test_set_result_allows_falsy_first_result():
    state = activity.ActivityState('a-1')
    state.set_result({})
    assert state._result == {}
    with pytest.raises(Exception):
        state.set_result({'x': 1})


def test_activity_states_skips_unknown_scheduled_event():
    events = [{
        'eventId': 2, 'eventType': 'ActivityTaskCompleted',
        'activityTaskCompletedEventAttributes': {
            'scheduledEventId': 99, 'result': '{"x": 1}'}}]
    assert event.activity_states_from_events(events) == {}


def test_activity_execution_invalid_json_context():
    ex = activity.ActivityExecution(MagicMock(), 'a-1', 'tok', 'not-json')
    assert ex.context == {}


def test_decider_register_reraises_non_already_exists():
    from garcon import decider
    worker = decider.DeciderWorker.__new__(decider.DeciderWorker)
    worker.client = MagicMock()
    worker.domain = 'd'
    worker.activities = []
    worker.task_list = 'wf'
    worker.version = '1.0'
    worker.client.register_domain.side_effect = exceptions.ClientError(
        {'Error': {'Code': 'ThrottlingException'}}, 'op')
    with pytest.raises(exceptions.ClientError):
        worker.register()


def test_worker_threads_are_daemon():
    import threading
    import garcon.activity as act

    captured = {}

    class FakeThread:
        def __init__(self, *args, **kwargs):
            captured.update(kwargs)
        def start(self):
            pass
        def join(self):
            pass

    fake_activity = MagicMock()
    fake_activity.name = 'a'
    worker = activity.ActivityWorker.__new__(activity.ActivityWorker)
    worker.activities = [fake_activity]
    worker.worker_activities = None
    orig = act.threading.Thread
    act.threading.Thread = FakeThread
    try:
        worker.run()
    finally:
        act.threading.Thread = orig
    assert captured.get('daemon') is True
