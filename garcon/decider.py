"""

Decider Worker
===============

The decider worker is focused on orchestrating which activity needs to be
executed and when based on the flow procided.
"""

import functools
import json
from collections.abc import Callable
from typing import Any

from garcon import activity, event, log
from garcon.sdk.swf.types import ALREADY_EXISTS_CODES


class DeciderWorker(log.GarconLogger):
    def __init__(self, flow: Any, register: bool = True) -> None:
        """Initialize the Decider Worker.

        Args:
            flow (module): Flow module.
            register (boolean): If this flow needs to be register on AWS.
        """

        self.client = flow.client
        self.flow = flow
        self.domain = flow.domain
        self.version = getattr(flow, "version", "1.0")
        self.activities = activity.find_workflow_activities(flow)
        self.task_list = flow.name
        self.on_exception = getattr(flow, "on_exception", None)

        if register:
            self.register()

    def get_history(self, identity: str, poll: dict[str, Any]) -> list[dict[str, Any]]:
        """Get all the history.

        The full history needs to be recovered from SWF to make sure that all
        the activities have been properly scheduled. With boto, only the last
        100 events are provided, this methods retrieves all events.

        Args:
            identity (string): The identity of the decider that pulls the information.
            poll (object): The poll object (see AWS SWF for details.)
        Return:
            list: All the events.
        """

        events = poll["events"]
        while "nextPageToken" in poll:
            poll = self.client.poll_for_decision_task(
                domain=self.domain,
                identity=identity,
                taskList=dict(name=self.task_list),
                nextPageToken=poll["nextPageToken"],
            )

            if "events" in poll:
                events += poll["events"]

        # Remove all the events that are related to decisions and only.
        return [e for e in events if not e["eventType"].startswith("Decision")]

    def get_activity_states(self, history: list[Any]) -> dict[str, dict[str, Any]]:
        """Get the activity states from the history.

        From the full history extract the different activity states. Those
        states contain

        Args:
            history (list): the full history.
        Return:
            dict: list of all the activities and their state. It only contains
                activities that have been scheduled with AWS.
        """

        return event.activity_states_from_events(history)

    def register(self) -> None:
        """Register the Workflow on SWF.

        To work, SWF needs to have pre-registered the domain, the workflow,
        and the different activities, this method takes care of this part.
        """

        registerables = []
        registerables.append(
            (
                self.client.register_domain,
                dict(name=self.domain, workflowExecutionRetentionPeriodInDays="90"),
            )
        )
        registerables.append(
            (
                self.client.register_workflow_type,
                dict(domain=self.domain, name=self.task_list, version=self.version),
            )
        )

        for current_activity in self.activities:
            registerables.append(
                (
                    self.client.register_activity_type,
                    dict(
                        domain=self.domain,
                        name=current_activity.name,
                        version=self.version,
                    ),
                )
            )

        for callable, data in registerables:
            try:
                callable(**data)
            except Exception as e:
                # Idempotent re-registration is expected; anything else
                # (throttling, auth, validation) must surface, not be
                # printed and silently swallowed.
                code = getattr(getattr(e, "response", None) or {}, "Error", {}).get(
                    "Code"
                )
                if code in ALREADY_EXISTS_CODES:
                    self.logger.info("%s already exists: %s", data.get("name"), e)
                    continue
                raise

    def create_decisions_from_flow(
        self,
        decisions: list[dict[str, Any]],
        activity_states: dict[str, dict[str, Any]],
        context: Any,
    ) -> None:
        """Create the decisions from the flow.

        Simple flows don't need a custom decider, since all the requirements
        can be provided at the activity level. Discovery of the next activity
        to schedule is thus very straightforward.

        Args:
            decisions (list): the layer decision for swf.
            activity_states (dict): all the state activities.
            context (dict): the context of the activities.
        """

        try:
            for current in activity.find_available_activities(
                self.flow, activity_states, context.current
            ):
                schedule_activity_task(decisions, current, version=self.version)
            else:
                activities = list(
                    activity.find_uncomplete_activities(
                        self.flow, activity_states, context.current
                    )
                )
                if not activities:
                    decisions.append(dict(decisionType="CompleteWorkflowExecution"))
        except Exception as e:
            decisions.append(
                dict(
                    decisionType="FailWorkflowExecution",
                    failWorkflowExecutionDecisionAttributes=dict(reason=str(e)),
                )
            )
            if self.on_exception:
                self.on_exception(self, e)
            self.logger.error(e, exc_info=True)

    def delegate_decisions(
        self,
        decisions: list[dict[str, Any]],
        decider: Callable[..., Any],
        history: dict[str, dict[str, Any]],
        context: Any,
    ) -> None:
        """Delegate the decisions.

        For more complex flows (the ones that have, for instance, optional
        activities), you can write your own decider. The decider receives a
        method `schedule` which schedule the activity if not scheduled yet,
        and if scheduled, returns its result.

        Args:
            decisions (list): the layer decision for swf.
            decider (callable): the decider (it needs to have schedule)
            history (dict): all the state activities and its history.
            context (dict): the context of the activities.
        """

        schedule_context = ScheduleContext()
        decider_schedule = functools.partial(
            schedule,
            decisions,
            schedule_context,
            history,
            context.current,
            version=self.version,
        )

        try:
            kwargs = dict(schedule=decider_schedule)

            # retro-compatibility.
            if "context" in decider.__code__.co_varnames:
                kwargs.update(context=context.workflow_input)

            decider(**kwargs)

            # When no exceptions are raised and the method decider has returned
            # it means that there i nothing left to do in the current decider.
            if schedule_context.completed:
                decisions.append(dict(decisionType="CompleteWorkflowExecution"))
        except activity.ActivityInstanceNotReadyException:
            pass
        except Exception as e:
            decisions.append(
                dict(
                    decisionType="FailWorkflowExecution",
                    failWorkflowExecutionDecisionAttributes=dict(reason=str(e)),
                )
            )
            if self.on_exception:
                self.on_exception(self, e)
            self.logger.error(e, exc_info=True)

    def run(self, identity: str | None = None) -> bool:
        """Run the decider.

        The decider defines which task needs to be launched and when based on
        the list of events provided. It looks at the list of all the available
        activities, and launch the ones that:

          * are not been scheduled yet.
          * have all the dependencies resolved.

        If the decider is not able to find an uncompleted activity, the
        workflow can safely mark its execution as complete.

        Args:
            identity (str): Identity of the worker making the request, which
                is recorded in the DecisionTaskStarted event in the AWS
                console. This enables diagnostic tracing when problems arise.

        Return:
            boolean: Always return true, so any loop on run can act as a long
                running process.
        """

        try:
            poll = self.client.poll_for_decision_task(
                domain=self.domain,
                taskList=dict(name=self.task_list),
                identity=identity or "",
            )
        except Exception as error:
            # Catch exceptions raised during poll() to avoid a Decider thread
            # dying & the daemon unable to process subsequent workflows.
            # AWS api limits on SWF calls are a common source of such
            # exceptions.

            # on_exception() can be overriden by the flow to send an alert
            # when such an exception occurs.
            if self.on_exception:
                self.on_exception(self, error)
            self.logger.error(error, exc_info=True)
            return True

        custom_decider = getattr(self.flow, "decider", None)

        if "events" not in poll:
            return True

        history = self.get_history(identity or "", poll)
        activity_states = self.get_activity_states(history)
        current_context = event.get_current_context(history)
        current_context.set_workflow_execution_info(poll, self.domain)

        decisions: list[dict[str, Any]] = []
        if not custom_decider:
            self.create_decisions_from_flow(decisions, activity_states, current_context)
        else:
            self.delegate_decisions(
                decisions, custom_decider, activity_states, current_context
            )
        self.client.respond_decision_task_completed(
            taskToken=poll.get("taskToken"), decisions=decisions
        )
        return True


class ScheduleContext:
    """
    Schedule Context
    ================

    The schedule context keeps track of all the current scheduling progress –
    which allows to easy determinate if there are more decisions to be taken
    or if the execution can be closed.
    """

    def __init__(self) -> None:
        """Create a schedule context."""

        self.completed = True

    def mark_uncompleted(self) -> None:
        """Mark the scheduling as completed.

        When a scheduling is completed, it means all the activities have been
        properly scheduled and they have all completed.
        """

        self.completed = False


def schedule_activity_task(
    decisions: list[dict[str, Any]],
    instance: Any,
    version: str = "1.0",
    id: str | None = None,
) -> None:
    """Schedule an activity task.

    Args:
        decisions (Layer1Decisions): the layer decision for swf.
        instance (ActivityInstance): the activity instance to schedule.
        version (str): the version of the activity instance.
        id (str): optional id of the activity instance.
    """

    decisions.append(
        dict(
            decisionType="ScheduleActivityTask",
            scheduleActivityTaskDecisionAttributes=dict(
                activityId=id or instance.id,
                activityType=dict(name=instance.activity_name, version=version),
                taskList=dict(name=instance.activity_worker.task_list),
                input=json.dumps(instance.create_execution_input()),
                heartbeatTimeout=str(instance.heartbeat_timeout),
                startToCloseTimeout=str(instance.timeout),
                scheduleToStartTimeout=str(instance.schedule_to_start),
                scheduleToCloseTimeout=str(instance.schedule_to_close),
            ),
        )
    )


def schedule(
    decisions: list[dict[str, Any]],
    schedule_context: ScheduleContext,
    history: dict[str, dict[str, Any]],
    context: dict[str, Any],
    schedule_id: str,
    current_activity: Any,
    requires: list[Any] | None = None,
    input: dict[str, Any] | None = None,
    version: str = "1.0",
) -> Any:
    """Schedule an activity.

    Scheduling an activity requires all the requirements to be completed (all
    activities should be marked as completed). The scheduler also mixes the
    input with the full execution context to send the data to the activity.

    Args:
        decisions (list): the layer decision for swf.
        schedule_context (dict): information about the schedule.
        history (dict): history of the execution.
        context (dict): context of the execution.
        schedule_id (str): the id of the activity to schedule.
        current_activity (Activity): the activity to run.
        requires (list): list of all requirements.
        input (dict): additional input for the context.
        version (str): the version of the activity to schedule.

    Throws:
        ActivityInstanceNotReadyException: if one of the activity in the
            requirements is not ready.

    Return:
        State: the state of the schedule (contains the response).
    """

    ensure_requirements(requires)
    activity_completed = set()
    result: dict[str, Any] = dict()

    instance_context = dict()
    instance_context.update(context or {})
    instance_context.update(input or {})

    for current in current_activity.instances(instance_context):
        current_id = f"{current.id}-{schedule_id}"
        states = history.get(current.activity_name, {}).get(current_id)

        if states:
            if states.get_last_state() == activity.ACTIVITY_COMPLETED:
                result.update(states.result or dict())
                activity_completed.add(True)
                continue

            activity_completed.add(False)
            schedule_context.mark_uncompleted()

            if states.get_last_state() != activity.ACTIVITY_FAILED:
                continue
            elif not current.retry or current.retry < activity.count_activity_failures(
                states
            ):
                raise Exception("The activity failures has exceeded its retry limit.")

        activity_completed.add(False)
        schedule_context.mark_uncompleted()
        schedule_activity_task(decisions, current, id=current_id, version=version)

    state = activity.ActivityState(current_activity.name)
    state.add_state(activity.ACTIVITY_SCHEDULED)

    if len(activity_completed) == 1 and True in activity_completed:
        state.add_state(activity.ACTIVITY_COMPLETED)
        state.set_result(result)
    return state


def ensure_requirements(requires: list[Any] | None) -> None:
    """Ensure scheduling meets requirements.

    Verify the state of the requirements to make sure the activity can be
    scheduled.

    Args:
        requires (list): list of all requirements.

    Throws:
        ActivityInstanceNotReadyException: if one of the activity in the
            requirements is not ready.
    """

    requires = requires or []
    for require in requires:
        if not require or require.get_last_state() != activity.ACTIVITY_COMPLETED:
            raise activity.ActivityInstanceNotReadyException()
