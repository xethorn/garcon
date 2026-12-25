import json
from typing import Any

from garcon import activity, context


def activity_states_from_events(
    events: list[Any],
) -> dict[str, dict[str, activity.ActivityState]]:
    """Get activity states from a list of events.

    The workflow events contain the different states of our activities. This
    method consumes the logs, and regenerates a dictionary with the list of
    all the activities and their states.

    Note:
        Please note: from the list of events, only activities that have been
        registered are accessible. For all the others that have not yet
        started, they won't be part of this list.

    Args:
        events (list): list of all the events.
    Return:
        dict: the activities and their state.
    """

    events = sorted(events, key=lambda item: item.get("eventId") or 0)
    event_id_info: dict[int, dict[str, Any]] = {}
    activity_events: dict[str, dict[str, activity.ActivityState]] = {}

    for event in events:
        event_id = event.get("eventId")
        event_type = event.get("eventType")

        if event_type == "ActivityTaskScheduled":
            activity_info = event.get("activityTaskScheduledEventAttributes")
            if not activity_info:
                continue
            activity_id = activity_info.get("activityId")
            activity_type = activity_info.get("activityType") or {}
            activity_name = activity_type.get("name")
            if event_id is not None and activity_id is not None:
                event_id_info.update(
                    {
                        event_id: {
                            "activity_name": activity_name,
                            "activity_id": activity_id,
                        }
                    }
                )
            if activity_name and activity_id:
                activity_events.setdefault(activity_name, {}).setdefault(
                    activity_id, activity.ActivityState(activity_id)
                ).add_state(activity.ACTIVITY_SCHEDULED)

        elif event_type in ("ActivityTaskFailed", "ActivityTaskCompleted"):
            if event_type == "ActivityTaskFailed":
                activity_info = event.get("activityTaskFailedEventAttributes")
            else:
                activity_info = event.get("activityTaskCompletedEventAttributes")
            if not activity_info:
                continue
            # Scheduled event may be trimmed from history: skip, don't crash.
            scheduled_id = activity_info.get("scheduledEventId")
            if scheduled_id is None:
                continue
            activity_event = event_id_info.get(scheduled_id)
            if not activity_event:
                continue
            activity_id = activity_event.get("activity_id")
            activity_name = activity_event.get("activity_name")
            if not activity_id or not activity_name:
                continue
            state = activity_events.setdefault(activity_name, {}).setdefault(
                activity_id, activity.ActivityState(activity_id)
            )
            state.add_state(
                activity.ACTIVITY_FAILED
                if event_type == "ActivityTaskFailed"
                else activity.ACTIVITY_COMPLETED
            )
            if event_type == "ActivityTaskCompleted":
                result = json.loads(activity_info.get("result") or "{}")
                state.set_result(result)

    return activity_events


def get_current_context(events: list[Any]) -> context.ExecutionContext:
    """Get the current context from the list of events.

    Each activity returns bits of information that needs to be provided to the
    next activities.

    Args:
        events (list): List of events.
    Return:
        ExecutionContext: The current context.
    """
    events = sorted(events, key=lambda item: item.get("eventId") or 0)
    return context.ExecutionContext(events)
