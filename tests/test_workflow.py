import asyncio
import uuid

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.worker import Worker

from rollouts.models import TASK_QUEUE, RolloutSpec, Stage
from rollouts.workflows import RolloutWorkflow


class Fake:
    """In-memory stand-in for Argo CD. Records every call."""

    def __init__(self, live=None, health=None):
        self.live = dict(live or {})        # app -> revision
        self.health = health or {}          # app -> list of statuses, last repeats
        self.calls = []

    def activities(self):
        f = self

        @activity.defn(name="previous_revision")
        async def previous_revision(app: str) -> str:
            f.calls.append(("previous", app))
            return f.live[app]

        @activity.defn(name="sync_app")
        async def sync_app(app: str, revision: str) -> None:
            f.calls.append(("sync", app, revision))
            f.live[app] = revision

        @activity.defn(name="check_health")
        async def check_health(app: str) -> str:
            seq = f.health.get(app, ["Healthy"])
            status = seq.pop(0) if len(seq) > 1 else seq[0]
            if status == "Degraded":
                raise ApplicationError(f"{app} is Degraded", non_retryable=True)
            return status

        @activity.defn(name="rollback_app")
        async def rollback_app(app: str, revision: str) -> None:
            f.calls.append(("rollback", app, revision))
            f.live[app] = revision

        return [previous_revision, sync_app, check_health, rollback_app]


def spec(**kw):
    return RolloutSpec(
        "api", "v2",
        [Stage("dev", "api-dev"), Stage("staging", "api-stg"),
         Stage("prod", "api-prod", needs_approval=True)], **kw)


LIVE = {"api-dev": "v1", "api-stg": "v1", "api-prod": "v1"}


async def run_with(env, fake, body):
    async with Worker(env.client, task_queue=TASK_QUEUE,
                      workflows=[RolloutWorkflow], activities=fake.activities()):
        return await body()


async def start(env, s):
    return await env.client.start_workflow(
        RolloutWorkflow.run, s, id=f"t-{uuid.uuid4()}", task_queue=TASK_QUEUE)


async def test_happy_path_with_approval(env):
    fake = Fake(LIVE)

    async def body():
        h = await start(env, spec())
        for _ in range(50):
            if "waiting for approval" in (await h.query(RolloutWorkflow.status))["current"]:
                break
            await asyncio.sleep(0.05)
        await h.signal(RolloutWorkflow.approve)
        return await h.result()

    r = await run_with(env, fake, body)
    assert r.status == "succeeded"
    assert r.completed == ["dev", "staging", "prod"]
    assert fake.live == {"api-dev": "v2", "api-stg": "v2", "api-prod": "v2"}


async def test_waits_for_progressing_then_healthy(env):
    fake = Fake(LIVE, health={"api-dev": ["Progressing", "Progressing", "Healthy"]})
    s = RolloutSpec("api", "v2", [Stage("dev", "api-dev")])

    async def body():
        return await (await start(env, s)).result()

    r = await run_with(env, fake, body)
    assert r.status == "succeeded"


async def test_degraded_stage_rolls_back_in_reverse_order(env):
    fake = Fake(LIVE, health={"api-stg": ["Degraded"]})

    async def body():
        return await (await start(env, spec())).result()

    r = await run_with(env, fake, body)
    assert r.status == "rolled_back"
    assert r.completed == ["dev"]
    assert r.rolled_back == ["api-stg", "api-dev"]
    assert fake.live["api-dev"] == "v1" and fake.live["api-stg"] == "v1"
    assert fake.live["api-prod"] == "v1"          # never touched


async def test_health_timeout_rolls_back(env):
    fake = Fake(LIVE, health={"api-dev": ["Progressing"]})
    s = RolloutSpec("api", "v2", [Stage("dev", "api-dev")], health_timeout_s=30)

    async def body():
        return await (await start(env, s)).result()

    r = await run_with(env, fake, body)
    assert r.status == "rolled_back"
    assert fake.live["api-dev"] == "v1"


async def test_reject_rolls_back_earlier_stages(env):
    fake = Fake(LIVE)

    async def body():
        h = await start(env, spec())
        for _ in range(50):
            if "waiting for approval" in (await h.query(RolloutWorkflow.status))["current"]:
                break
            await asyncio.sleep(0.05)
        await h.signal(RolloutWorkflow.reject)
        return await h.result()

    r = await run_with(env, fake, body)
    assert r.status == "rejected"
    assert r.rolled_back == ["api-stg", "api-dev"]
    assert fake.live == LIVE


async def test_approval_timeout_rolls_back(env):
    fake = Fake(LIVE)

    async def body():
        return await (await start(env, spec(approval_timeout_s=120))).result()

    r = await run_with(env, fake, body)
    assert r.status == "approval_timeout"
    assert fake.live == LIVE


async def test_cancel_during_health_wait_rolls_back(env):
    fake = Fake(LIVE, health={"api-dev": ["Progressing"]})
    s = RolloutSpec("api", "v2", [Stage("dev", "api-dev")], health_timeout_s=10_000)

    async def body():
        h = await start(env, s)
        for _ in range(100):
            if fake.calls and fake.calls[-1][0] == "sync":
                break
            await asyncio.sleep(0.05)
        await h.cancel()
        with pytest.raises(WorkflowFailureError):
            await h.result()

    await run_with(env, fake, body)
    assert fake.live["api-dev"] == "v1"
