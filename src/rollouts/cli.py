"""rollouts start|approve|reject|status|result, against a running Temporal server."""
import argparse
import asyncio
import os

from temporalio.client import Client

from .models import TASK_QUEUE, RolloutSpec, Stage
from .workflows import RolloutWorkflow


def _stage(text: str) -> Stage:
    # name=app or name=app:approve
    name, rest = text.split("=", 1)
    app, _, flag = rest.partition(":")
    return Stage(name=name, app=app, needs_approval=(flag == "approve"))


async def run(a: argparse.Namespace) -> None:
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    wid = f"rollout-{a.service}-{a.revision}" if a.cmd == "start" else a.workflow_id
    if a.cmd == "start":
        spec = RolloutSpec(a.service, a.revision, [_stage(s) for s in a.stage])
        await client.start_workflow(RolloutWorkflow.run, spec, id=wid, task_queue=TASK_QUEUE)
        print(wid)
        return
    h = client.get_workflow_handle(wid)
    if a.cmd == "approve":
        await h.signal(RolloutWorkflow.approve)
    elif a.cmd == "reject":
        await h.signal(RolloutWorkflow.reject)
    elif a.cmd == "status":
        print(await h.query(RolloutWorkflow.status))
    elif a.cmd == "result":
        print(await h.result())


def main() -> None:
    p = argparse.ArgumentParser(prog="rollouts")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("start")
    s.add_argument("service")
    s.add_argument("revision")
    s.add_argument("--stage", action="append", required=True,
                   help="name=argocd-app, add :approve to gate it, repeat per stage")
    for c in ("approve", "reject", "status", "result"):
        sub.add_parser(c).add_argument("workflow_id")
    asyncio.run(run(p.parse_args()))
