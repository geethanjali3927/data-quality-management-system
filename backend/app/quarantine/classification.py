"""Record outcome classification shared by pipeline execution and tests."""

from typing import Literal

RecordOutcome = Literal["clean", "quarantined"]


def classify_record(*, has_blocking_violation: bool) -> RecordOutcome:
    """Quarantine a record only when it has at least one blocking finding."""
    return "quarantined" if has_blocking_violation else "clean"
