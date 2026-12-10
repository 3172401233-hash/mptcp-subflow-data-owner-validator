"""Exception types used by the validator."""


class MPTCPValidatorError(RuntimeError):
    """Base class for validator failures."""


class MemoryLimitError(MPTCPValidatorError):
    """A bounded registry or queue reached its item or byte limit."""


class ProtocolViolation(MPTCPValidatorError):
    """An event violated the single-sequence or single-owner contract."""


class AcceptanceFailure(MPTCPValidatorError):
    """One or more acceptance gates failed."""
