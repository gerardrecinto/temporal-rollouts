import asyncio
import os

from temporalio.client import Client
from temporalio.worker import Worker

from .activities import ALL
from .models import TASK_QUEUE
from .workflows import RolloutWorkflow


async def run() -> None:
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    worker = Worker(client, task_queue=TASK_QUEUE, workflows=[RolloutWorkflow], activities=ALL)
    print(f"worker up on task queue '{TASK_QUEUE}'")
    await worker.run()


def main() -> None:
    asyncio.run(run())
