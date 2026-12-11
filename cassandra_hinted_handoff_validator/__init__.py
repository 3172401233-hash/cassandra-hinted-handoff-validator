"""Cassandra hinted handoff generation-fenced validator.

The package is a deterministic, standard-library-only in-process model of
Cassandra token ownership, hinted handoff, replay ordering and repair.
"""

from .acceptance import AcceptanceReport, run_acceptance
from .bounded import CapacityExceeded, MemoryLimits, Watermark
from .coordinator import Coordinator, HandoffCluster
from .models import (
    ApplyOutcome,
    Hint,
    HintStatus,
    Mutation,
    Operation,
    ReplayEnvelope,
    WriteResult,
)
from .performance import PerformanceBudget, evaluate_latency_budget, run_modeled_benchmark
from .repair import RepairFrame, RepairManager, RepairRange, RepairTask
from .scenario import IncidentReport, build_incident_cluster, run_incident
from .storage import Replica
from .topology import NodeInfo, TokenRing, Topology, TopologyBinding
from .validator import SafetyValidator

__version__ = "1.0.0"

__all__ = [
    "AcceptanceReport",
    "ApplyOutcome",
    "CapacityExceeded",
    "Coordinator",
    "HandoffCluster",
    "Hint",
    "HintStatus",
    "IncidentReport",
    "MemoryLimits",
    "Mutation",
    "NodeInfo",
    "Operation",
    "PerformanceBudget",
    "Replica",
    "RepairFrame",
    "RepairManager",
    "RepairRange",
    "RepairTask",
    "ReplayEnvelope",
    "SafetyValidator",
    "TokenRing",
    "Topology",
    "TopologyBinding",
    "Watermark",
    "WriteResult",
    "build_incident_cluster",
    "evaluate_latency_budget",
    "run_acceptance",
    "run_incident",
    "run_modeled_benchmark",
]
