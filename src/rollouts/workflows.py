import asyncio
from datetime import timedelta
from typing import Dict, List, Optional

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from .models import RolloutResult, RolloutSpec
    from . import activities

SHORT = dict(start_to_close_timeout=timedelta(seconds=30),
             retry_policy=RetryPolicy(maximum_attempts=5, backoff_coefficient=2.0))


@workflow.defn
class RolloutWorkflow:
    """Walk a revision through stages. If any stage fails or is rejected,
    roll back every stage that already changed, newest first."""

    def __init__(self) -> None:
        self._approved: Optional[bool] = None
        self._current = "not started"
        self._done: List[str] = []

    @workflow.signal
    def approve(self) -> None:
        self._approved = True

    @workflow.signal
    def reject(self) -> None:
        self._approved = False

    @workflow.query
    def status(self) -> Dict:
        return {"current": self._current, "completed": self._done}

    @workflow.run
    async def run(self, spec: RolloutSpec) -> RolloutResult:
        previous: Dict[str, str] = {}   # app -> revision to return to
        synced: List[str] = []          # apps we changed, in order

        async def rollback(reason: str, status: str) -> RolloutResult:
            self._current = "rolling back"
            undone: List[str] = []
            for app in reversed(synced):
                # Cleanup must still run if the workflow itself was cancelled.
                await asyncio.shield(workflow.execute_activity(
                    activities.rollback_app, args=[app, previous[app]], **SHORT))
                undone.append(app)
            self._current = status
            return RolloutResult(status=status, completed=list(self._done),
                                 rolled_back=undone, reason=reason)

        for stage in spec.stages:
            if stage.needs_approval:
                self._current = f"waiting for approval: {stage.name}"
                self._approved = None
                try:
                    await workflow.wait_condition(
                        lambda: self._approved is not None,
                        timeout=timedelta(seconds=spec.approval_timeout_s))
                except asyncio.TimeoutError:
                    return await rollback(f"no approval for {stage.name}", "approval_timeout")
                if not self._approved:
                    return await rollback(f"{stage.name} rejected", "rejected")

            self._current = f"deploying: {stage.name}"
            try:
                previous[stage.app] = await workflow.execute_activity(
                    activities.previous_revision, stage.app, **SHORT)
                await workflow.execute_activity(
                    activities.sync_app, args=[stage.app, spec.revision], **SHORT)
                synced.append(stage.app)

                waited = 0
                while True:
                    health = await workflow.execute_activity(
                        activities.check_health, stage.app, **SHORT)
                    if health == "Healthy":
                        break
                    waited += 10
                    if waited > spec.health_timeout_s:
                        raise RuntimeError(f"{stage.app} not healthy after {spec.health_timeout_s}s")
                    await workflow.sleep(10)
            except (ActivityError, RuntimeError) as e:
                return await rollback(f"{stage.name} failed: {e}", "rolled_back")
            except asyncio.CancelledError:
                await rollback("cancelled", "cancelled")
                raise

            self._done.append(stage.name)

        self._current = "succeeded"
        return RolloutResult(status="succeeded", completed=list(self._done))
