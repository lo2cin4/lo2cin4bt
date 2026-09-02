"""Compatibility import for the neutral candidate-detail artifact contract.

Runtime artifact semantics belong to :mod:`runtime_contracts`; the app layer
keeps this import path only for existing callers while dependencies migrate.
"""

from runtime_contracts.candidate_detail_locator import (
    LOCATOR_CONTRACT_ID,
    LOCATOR_READER,
    LOCATOR_SCHEMA_VERSION,
    LOCATOR_SOURCE,
    LOCATOR_STATUS,
    REQUIRED_TABLE_ALTERNATIVES,
    CandidateDetailLocatorError,
    build_candidate_detail_locator,
    load_candidate_detail_index,
    load_validated_shared_locator,
    resolve_shared_locator_table_paths,
    validate_candidate_detail_locator,
    validate_required_candidate_detail_tables,
    write_candidate_detail_index,
)

__all__ = [
    "LOCATOR_CONTRACT_ID",
    "LOCATOR_READER",
    "LOCATOR_SCHEMA_VERSION",
    "LOCATOR_SOURCE",
    "LOCATOR_STATUS",
    "REQUIRED_TABLE_ALTERNATIVES",
    "CandidateDetailLocatorError",
    "build_candidate_detail_locator",
    "load_candidate_detail_index",
    "load_validated_shared_locator",
    "resolve_shared_locator_table_paths",
    "validate_candidate_detail_locator",
    "validate_required_candidate_detail_tables",
    "write_candidate_detail_index",
]
