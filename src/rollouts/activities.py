import asyncio
import os

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .argocd import ArgoCD


def _client() -> ArgoCD:
    return ArgoCD(os.environ["ARGOCD_URL"], os.environ["ARGOCD_TOKEN"])


@activity.defn
async def previous_revision(app: str) -> str:
    """Record what is live before we change anything, so rollback knows where to go."""
    return await asyncio.to_thread(_client().current_revision, app)


@activity.defn
async def sync_app(app: str, revision: str) -> None:
    await asyncio.to_thread(_client().sync, app, revision)


@activity.defn
async def check_health(app: str) -> str:
    """One health probe. The workflow loops on this with a timer, so a slow
    rollout is a retry loop in history, not a long blocking call."""
    status = await asyncio.to_thread(_client().health, app)
    if status == "Degraded":
        raise ApplicationError(f"{app} is Degraded", non_retryable=True)
    return status


@activity.defn
async def rollback_app(app: str, revision: str) -> None:
    c = _client()
    hid = await asyncio.to_thread(c.history_id_for, app, revision)
    await asyncio.to_thread(c.rollback, app, hid)


ALL = [previous_revision, sync_app, check_health, rollback_app]
