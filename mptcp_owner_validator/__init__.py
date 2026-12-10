"""MPTCP subflow data ownership validator.

The package is a deterministic, in-process reference runtime and acceptance
checker.  It does not send real MPTCP packets or modify kernel networking.
"""

from .acceptance import CampaignReport, run_campaign
from .engine import MPTCPMigrationEngine, SimulationConfig, run_simulation
from .legacy import run_legacy_incident
from .models import VERSION

__all__ = [
    "VERSION",
    "CampaignReport",
    "MPTCPMigrationEngine",
    "SimulationConfig",
    "run_campaign",
    "run_legacy_incident",
    "run_simulation",
]

__version__ = VERSION
