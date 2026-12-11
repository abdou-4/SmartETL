"""Deterministic validation of AI mapping proposals (Phase 4.1).

After the model answers, SmartETL re-checks EVERYTHING locally. The AI
never overrides deterministic validation:

- source and destination column existence (the model must not invent
  column names - invented ones are rejected, not renamed);
- duplicate mappings: two source columns claiming the same destination
  column are a conflict; one source column used twice is an error;
- data-type compatibility is RECOMPUTED from the real dtypes (the model's
  ``compatibility_status`` is only its estimate; the deterministic verdict
  wins and is what the interface displays);
- primary-key coverage: an unmapped destination primary-key column is a
  warning (the pipeline may legitimately leave it to a serial/identity);
- existing-mapping conflicts: entries of the configured ``column_mapping``
  the proposal would change are reported explicitly.

Issues are split into ``errors`` (the proposal as a whole stays unusable)
and ``warnings`` (displayed, mapping still saveable). No automatic type
casting is ever generated, and no Python or SQL is produced here - a
mapping that needs transformation logic is marked as requiring a later
transformation-recommendation phase.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ai.mapping.schemas import MappingProposal, ProposedMapping

# ---- data-type classification --------------------------------------------- #

_NUMERIC_TOKENS = ("int", "decimal", "numeric", "float", "real", "double",
                   "number", "serial", "bigint", "smallint", "mediumint",
                   "tinyint", "money")
_TEXT_TOKENS = ("char", "text", "string", "varchar", "uuid", "enum",
                "clob")
_DATETIME_TOKENS = ("timestamp", "datetime", "date", "time")
_BOOLEAN_TOKENS = ("bool", "boolean", "bit")
_JSON_TOKENS = ("json", "jsonb")

# pandas dtype prefixes -> logical class.
PANDAS_CLASS = {
    "int": "numeric", "float": "numeric", "uint": "numeric",
    "complex": "numeric", "datetime": "datetime", "object": "text",
    "str": "text", "bool": "boolean", "bytes": "binary",
    "category": "text", "timedelta": "duration",
}


def _logical_class_of_type(type_text: str) -> str:
    lowered = str(type_text).lower()
    if any(token in lowered for token in _JSON_TOKENS):
        return "json"
    if any(token in lowered for token in _NUMERIC_TOKENS):
        return "numeric"
    if any(token in lowered for token in _BOOLEAN_TOKENS):
        return "boolean"
    if any(token in lowered for token in _DATETIME_TOKENS):
        return "datetime"
    if any(token in lowered for token in _TEXT_TOKENS):
        return "text"
    if "binary" in lowered or "bytea" in lowered:
        return "binary"
    if "duration" in lowered or "interval" in lowered:
        return "duration"
    return "other"


def source_column_class(dtype: str | None) -> str:
    """The logical class of a pandas dtype (``int64`` -> numeric, ...)."""
    lowered = str(dtype or "").lower()
    if lowered.startswith("datetime64") or lowered.startswith("timestamp"):
        return "datetime"
    for prefix, cls in PANDAS_CLASS.items():
        if lowered.startswith(prefix):
            return cls
    return "text"


def type_compatibility(source_dtype: str | None,
                       destination_type: str | None) -> str:
    """Deterministic compatibility verdict: compatible | review_required |
    incompatible.

    Same logical class is compatible; a source numeric into a text/json
    destination or a source text into a numeric destination needs a
    conversion (review_required - the later transformation phase decides);
    clearly conflicting classes (datetime into numeric, boolean into
    datetime, binary into everything non-binary) are incompatible.
    """
    source = source_column_class(source_dtype)
    dest = _logical_class_of_type(destination_type)
    if source == dest:
        return "compatible"
    numeric_flex = {"numeric", "json"}
    if source in numeric_flex and dest in numeric_flex:
        return "review_required"
    if source == "text" and dest in numeric_flex:
        return "review_required"
    if source == "numeric" and dest == "text":
        return "review_required"
    if source == "datetime" and dest == "text":
        return "review_required"
    if source == "boolean" and dest == "text":
        return "review_required"
    return "incompatible"


# ---- the validation result ------------------------------------------------- #


@dataclass
class MappingIssue:
    """One deterministic validation finding (safe to display)."""

    level: str          # "error" | "warning"
    code: str           # short machine-readable tag
    message: str
    source_column: str | None = None
    destination_column: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {"level": self.level, "code": self.code,
                "message": self.message,
                "source_column": self.source_column,
                "destination_column": self.destination_column}


@dataclass
class ValidatedMapping:
    """One proposed mapping with the deterministic verdict attached."""

    source_column: str
    destination_column: str
    confidence: float
    rationale: str
    model_status: str            # the model's compatibility estimate
    deterministic_status: str    # recomputed - what the interface shows
    issues: list[MappingIssue] = field(default_factory=list)
    changes_existing: bool = False
    exists_in_current_mapping: bool = False

    @property
    def status(self) -> str:
        """The effective compatibility status (deterministic verdict)."""
        return self.deterministic_status


@dataclass
class MappingValidation:
    """The complete deterministic validation of one proposal."""

    mappings: list[ValidatedMapping] = field(default_factory=list)
    issues: list[MappingIssue] = field(default_factory=list)
    unmapped_source_columns: list[str] = field(default_factory=list)
    unmapped_destination_columns: list[str] = field(default_factory=list)

    @property
    def valid(self) -> bool:
        """True when no ERROR-level issue was found."""
        return not any(issue.level == "error" for issue in self.issues)

    def errors(self) -> list[MappingIssue]:
        return [issue for issue in self.issues if issue.level == "error"]

    def warnings(self) -> list[MappingIssue]:
        return [issue for issue in self.issues if issue.level == "warning"]


# ---- the validator ---------------------------------------------------------- #


def validate_proposal(proposal: MappingProposal,
                      source_columns: list[str],
                      destination_schema: dict,
                      existing_mapping: dict | None = None,
                      source_dtypes: dict[str, str] | None = None,
                      ) -> MappingValidation:
    """Validate a proposal against the REAL source and destination schemas.

    ``source_columns`` - the column names of the selected dataset (from the
    profiling engine); ``destination_schema`` - the inspected destination
    (``ai.mapping.destination.extract_destination_schema``);
    ``existing_mapping`` - the currently configured ``column_mapping`` of
    this destination (DataFrame column -> destination column);
    ``source_dtypes`` - the pandas dtype per source column (from the same
    profiling engine report, used for the deterministic type checks).
    """
    source_names = [str(name) for name in source_columns]
    source_set = set(source_names)
    destination_names = {str(column["name"]): column
                         for column in (destination_schema.get("columns")
                                        or [])}
    existing = {str(source): str(dest)
                for source, dest in (existing_mapping or {}).items()}
    dtypes = {str(name): str(dtype)
              for name, dtype in (source_dtypes or {}).items()}
    source_dtypes = dtypes

    validation = MappingValidation()

    for mapping in proposal.mappings:
        issues: list[MappingIssue] = []
        source = str(mapping.source_column)
        destination = str(mapping.destination_column)
        if source not in source_set:
            issues.append(MappingIssue(
                "error", "unknown_source_column",
                f"Source column '{source}' does not exist in the selected "
                f"dataset - the mapping was rejected.",
                source_column=source, destination_column=destination))
        if destination not in destination_names:
            issues.append(MappingIssue(
                "error", "unknown_destination_column",
                f"Destination column '{destination}' does not exist in the "
                f"destination schema - the mapping was rejected.",
                source_column=source, destination_column=destination))
        deterministic = type_compatibility(
            source_dtypes.get(source),
            destination_names.get(destination, {}).get("type")
            if destination in destination_names else None)
        if deterministic == "incompatible":
            issues.append(MappingIssue(
                "warning", "incompatible_types",
                f"'{source}' ({source_dtypes.get(source, 'unknown type')}) "
                f"cannot populate '{destination}' "
                f"({destination_names.get(destination, {}).get('type', '?')})"
                f" without transformation logic - a later phase would have "
                f"to recommend it.",
                source_column=source, destination_column=destination))
        elif deterministic == "review_required" \
                and mapping.compatibility_status == "compatible":
            issues.append(MappingIssue(
                "warning", "conversion_needed",
                f"'{source}' -> '{destination}' needs a conversion "
                f"(the model called it compatible; the deterministic check "
                f"marks it review_required).",
                source_column=source, destination_column=destination))
        validation.mappings.append(ValidatedMapping(
            source_column=source, destination_column=destination,
            confidence=float(mapping.confidence),
            rationale=str(mapping.rationale),
            model_status=str(mapping.compatibility_status),
            deterministic_status=deterministic,
            issues=issues,
            changes_existing=existing.get(source) not in (None, destination),
            exists_in_current_mapping=existing.get(source) == destination))
        validation.issues.extend(issues)

    # ---- duplicate / conflicting mappings --------------------------------- #
    by_destination: dict[str, list[ValidatedMapping]] = {}
    by_source: dict[str, list[ValidatedMapping]] = {}
    for validated in validation.mappings:
        by_destination.setdefault(validated.destination_column,
                                  []).append(validated)
        by_source.setdefault(validated.source_column, []).append(validated)
    for destination, entries in by_destination.items():
        if len(entries) > 1:
            sources = ", ".join(entry.source_column for entry in entries)
            validation.issues.append(MappingIssue(
                "error", "conflicting_destination",
                f"Destination column '{destination}' received "
                f"{len(entries)} conflicting mappings ({sources}) - keep "
                f"at most one.", destination_column=destination))
            for entry in entries:
                entry.issues.append(MappingIssue(
                    "error", "conflicting_destination",
                    f"Conflicts with another proposed source for "
                    f"'{destination}'.",
                    source_column=entry.source_column,
                    destination_column=destination))
    for source, entries in by_source.items():
        if len(entries) > 1:
            validation.issues.append(MappingIssue(
                "error", "duplicated_source",
                f"Source column '{source}' was proposed "
                f"{len(entries)} times - keep at most one mapping.",
                source_column=source))

    # ---- missing coverage -------------------------------------------------- #
    mapped_destinations = set(by_destination)
    unmapped_destinations = [name for name in destination_names
                             if name not in mapped_destinations]
    validation.unmapped_destination_columns = unmapped_destinations
    validation.unmapped_source_columns = [
        name for name in source_names
        if name not in set(by_source)]
    primary_key = [str(name) for name in
                   (destination_schema.get("primary_key") or [])]
    for pk_column in primary_key:
        if pk_column in unmapped_destinations:
            validation.issues.append(MappingIssue(
                "warning", "primary_key_unmapped",
                f"Primary-key column '{pk_column}' receives no mapping - "
                f"make sure the destination fills it (for example with a "
                f"serial/identity default).",
                destination_column=pk_column))
    model_unmapped_destination = set(
        str(name) for name in proposal.unmapped_destination_columns)
    if proposal.mappings and model_unmapped_destination \
            and model_unmapped_destination != set(unmapped_destinations):
        validation.issues.append(MappingIssue(
            "warning", "model_report_adjusted",
            "The deterministic check recomputed the unmapped destination "
            "columns; the model's list was adjusted."))

    # ---- changes to the existing mapping ----------------------------------- #
    for validated in validation.mappings:
        if validated.changes_existing:
            validation.issues.append(MappingIssue(
                "warning", "changes_existing_mapping",
                f"'{validated.source_column}' is currently mapped to "
                f"'{existing[validated.source_column]}'; the proposal would "
                f"change it to '{validated.destination_column}'.",
                source_column=validated.source_column,
                destination_column=validated.destination_column))
    for source, destination in existing.items():
        if source in source_set and destination not in mapped_destinations:
            validation.issues.append(MappingIssue(
                "warning", "existing_mapping_dropped",
                f"The existing mapping '{source}' -> '{destination}' is not "
                f"part of the proposal and would be removed when the "
                f"proposal is saved.",
                source_column=source, destination_column=destination))

    for message in proposal.warnings:
        validation.issues.append(MappingIssue(
            "warning", "model_warning", str(message)))

    return validation


def validate_final_mapping(mapping: dict[str, str],
                           source_columns: list[str],
                           destination_schema: dict,
                           existing_mapping: dict | None = None,
                           source_dtypes: dict[str, str] | None = None,
                           ) -> MappingValidation:
    """Deterministic validation of the FINAL (manually approved) mapping.

    Used for the "Validate the final mapping" step and before saving: it
    reuses :func:`validate_proposal` with a synthetic proposal built from
    the approved entries, so the checks (column existence, duplicate
    destinations, type compatibility, primary-key coverage, changes to the
    existing mapping) are EXACTLY the ones applied to the AI proposal.
    """
    synthetic = MappingProposal(
        mappings=[ProposedMapping(
            source_column=str(source), destination_column=str(destination),
            confidence=1.0, rationale="manually approved entry",
            compatibility_status="compatible")
            for source, destination in dict(mapping or {}).items()])
    return validate_proposal(synthetic, source_columns, destination_schema,
                             existing_mapping=existing_mapping,
                             source_dtypes=source_dtypes)


def final_mapping_from(validation: MappingValidation,
                       decisions: dict[str, dict] | None = None,
                       source_columns: list[str] | None = None) -> dict[str, str]:
    """The approved ``column_mapping`` (DataFrame column -> destination).

    ``decisions`` maps a source column to ``{"destination": str | None,
    "decision": "approved" | "rejected" | None}`` - the interface's manual
    corrections. Only explicitly APPROVED entries with a destination are
    kept; a destination claimed twice stays out (deterministic rule, not
    the model's).
    """
    decisions = decisions or {}
    mapping: dict[str, str] = {}
    claimed: dict[str, str] = {}
    for validated in validation.mappings:
        decision = decisions.get(validated.source_column, {})
        destination = decision.get("destination", None)
        if destination is None:
            destination = validated.destination_column
        if decision.get("decision") != "approved":
            continue
        if not destination:
            continue
        if destination in claimed:
            continue  # conflicting claim: deterministic rule wins
        mapping[validated.source_column] = destination
        claimed[destination] = validated.source_column
    return mapping
