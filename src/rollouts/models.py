from dataclasses import dataclass, field
from typing import List, Optional

TASK_QUEUE = "rollouts"


@dataclass
class Stage:
    """One environment in the rollout, for example dev, staging, prod."""
    name: str
    app: str                      # Argo CD application name
    needs_approval: bool = False  # wait for an approve signal before syncing


@dataclass
class RolloutSpec:
    service: str
    revision: str
    stages: List[Stage]
    health_timeout_s: int = 300
    approval_timeout_s: int = 3600


@dataclass
class RolloutResult:
    status: str                   # succeeded, rolled_back, rejected, approval_timeout
    completed: List[str] = field(default_factory=list)
    rolled_back: List[str] = field(default_factory=list)
    reason: Optional[str] = None
