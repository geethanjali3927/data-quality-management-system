"""Request and response models for persistent pipeline runs."""

from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    model_validator,
)

NonEmptyString = Annotated[StrictStr, Field(min_length=1)]
LiteralStatus = Literal["queued", "running", "succeeded", "failed", "cancelled"]


class RunModel(BaseModel):
    """Strict field handling shared by run API models."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class RunRecordInput(RunModel):
    """One source row submitted as a JSON object."""

    payload: dict[str, Any]
    source_record_id: NonEmptyString | None = None
    row_number: StrictInt | None = Field(default=None, gt=0)


class RunSourceFileInput(RunModel):
    """An inline source file and its parsed rows."""

    name: NonEmptyString
    records: list[RunRecordInput] = Field(default_factory=list)

    @model_validator(mode="after")
    def unique_record_identities(self) -> "RunSourceFileInput":
        record_ids = [
            record.source_record_id
            if record.source_record_id is not None
            else f"row-{record.row_number if record.row_number is not None else index}"
            for index, record in enumerate(self.records, start=1)
        ]
        if len(set(record_ids)) != len(record_ids):
            raise ValueError("source record identifiers must be unique within a file")
        row_numbers = [record.row_number for record in self.records if record.row_number]
        if len(set(row_numbers)) != len(row_numbers):
            raise ValueError("source row numbers must be unique within a file")
        return self


class RunDatasetInput(RunModel):
    """Dataset and source files participating in a pipeline run."""

    dataset_id: NonEmptyString
    source_files: list[RunSourceFileInput] = Field(min_length=1)


class RunCreate(RunModel):
    """A complete, immutable run request with all dataset inputs."""

    datasets: list[RunDatasetInput] = Field(min_length=1)

    @model_validator(mode="after")
    def unique_datasets(self) -> "RunCreate":
        dataset_ids = [dataset.dataset_id for dataset in self.datasets]
        if len(set(dataset_ids)) != len(dataset_ids):
            raise ValueError("each dataset may participate only once in a run")
        return self


class RunExclusion(RunModel):
    """A source record intentionally accounted for outside clean/quarantine."""

    source_record_id: NonEmptyString
    reason: NonEmptyString


class RunDatasetResponse(RunModel):
    run_dataset_id: NonEmptyString
    dataset_id: NonEmptyString
    schema_version_id: NonEmptyString
    status: LiteralStatus
    progress_records: int = Field(ge=0)
    input_records: int = Field(ge=0)
    clean_records: int = Field(ge=0)
    quarantined_records: int = Field(ge=0)
    explicitly_accounted_records: int = Field(ge=0)
    exclusions: list[RunExclusion] = Field(default_factory=list)
    reconciled: StrictBool


class RunResponse(RunModel):
    run_id: NonEmptyString
    status: LiteralStatus
    idempotency_key: StrictStr | None
    created_at: NonEmptyString
    started_at: StrictStr | None
    ended_at: StrictStr | None
    error_code: StrictStr | None
    retry_count: int = Field(ge=0)
    processed_records: int = Field(ge=0)
    total_records: int = Field(ge=0)
    progress_percent: float = Field(ge=0, le=100)
    datasets: list[RunDatasetResponse]


class RunListResponse(RunModel):
    runs: list[RunResponse]
    limit: int
    offset: int
