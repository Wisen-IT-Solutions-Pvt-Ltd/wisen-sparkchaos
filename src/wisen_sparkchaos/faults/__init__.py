"""Fault implementations. Importing this package registers all built-in fault types."""

from .base import CallEffect, Fault, FaultDescriptor, Schedule, build_fault, fault_types, register_fault
from .calls import (
    CheckpointFault,
    DependencyFault,
    InterruptionFault,
    ServiceFault,
    StorageFault,
    register_exception,
)
from .data import DataCorruption, SchemaChange, SchemaDrift, SkewFault, skew_ratio
from .environment import NetworkFault, ResourcePressure, SparkConfFault, ViewFault
from .tasks import ExecutorLoss, TaskFailure, UdfFault

__all__ = [
    "CallEffect",
    "CheckpointFault",
    "DataCorruption",
    "DependencyFault",
    "ExecutorLoss",
    "Fault",
    "FaultDescriptor",
    "InterruptionFault",
    "NetworkFault",
    "ResourcePressure",
    "Schedule",
    "SchemaChange",
    "SchemaDrift",
    "ServiceFault",
    "SkewFault",
    "SparkConfFault",
    "StorageFault",
    "TaskFailure",
    "UdfFault",
    "ViewFault",
    "build_fault",
    "fault_types",
    "register_exception",
    "register_fault",
    "skew_ratio",
]
