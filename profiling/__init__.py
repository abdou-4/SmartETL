"""SmartETL Data Profiling and Quality Engine (Phase 2).

A pure-pandas, deterministic, Streamlit-free library:

- :func:`profile_dataframe` - full structured profile of one DataFrame
  (dataset statistics, per-column statistics, duplicates, issues, optional
  quality-rule results and metrics).
- :func:`run_quality_checks` - execute the configured rules (not_null,
  unique, email_format, no_whitespace, allowed_values) against a DataFrame.
- :func:`compute_quality_metrics` - completeness, duplicate rate and
  validation rate, reported separately (never merged into one score).
- :func:`compare_profiles` - before/after comparison of two profiles.
- :func:`report_to_json` / :func:`report_to_markdown` /
  :func:`write_report_files` - report rendering and timestamped file export.

Everything here is read-only: input DataFrames are never modified, source
data is never written back, and no database is contacted by this package
(extraction and orchestration live in ``etl.py``, which reuses these
functions for its ``profile`` and ``quality-check`` commands).
"""

from __future__ import annotations

from profiling.profiler import (ISSUE_CATEGORIES, compare_profiles,
                                detect_issues, profile_dataframe)
from profiling.quality import (CHECK_FUNCTIONS, DATA_TYPE_FAMILIES, EMAIL_RE,
                               RULE_SPECS, RuleSpec, compute_quality_metrics,
                               failed_error_rules, register_rule_type,
                               rule_spec, rule_types, run_quality_checks)
from profiling.results import (DatasetQuality, QualityReport, RuleResult,
                               build_dataset_quality, build_rule_results)
from profiling.reports import (quality_outcome_to_markdown, quality_stem,
                               report_to_json, report_to_markdown,
                               timestamped_stem, write_quality_report_files,
                               write_report_files)
from profiling.rules import (DATASET_STAGES, DEFAULT_EXECUTION_MODE,
                             EXECUTION_MODES, RAW_STAGE, SEVERITIES,
                             TRANSFORMED_STAGE, rules_apply_at,
                             stage_rules, validate_quality_section)
from profiling.rules import rule_column_for_stage
from profiling.rules import ALL_STAGES as RULE_STAGE_ALL
from profiling.rules import COMBINED_STAGE as COMBINED_STAGE
from profiling.statistics import (CATEGORICAL_MAX_UNIQUE, column_statistics,
                                  dataset_statistics, duplicate_statistics)

__version__ = "4.0.0"

__all__ = [
    "profile_dataframe", "detect_issues", "compare_profiles",
    "run_quality_checks", "compute_quality_metrics", "failed_error_rules",
    "validate_quality_section", "report_to_json", "report_to_markdown",
    "write_report_files", "timestamped_stem", "dataset_statistics",
    "column_statistics", "duplicate_statistics", "EMAIL_RE",
    "SEVERITIES", "ISSUE_CATEGORIES",
    "CATEGORICAL_MAX_UNIQUE", "stage_rules", "rule_column_for_stage",
    "RAW_STAGE", "TRANSFORMED_STAGE", "COMBINED_STAGE", "RULE_STAGE_ALL",
    "DATASET_STAGES", "EXECUTION_MODES", "DEFAULT_EXECUTION_MODE",
    "rules_apply_at",
    # rule-type registry (extensible)
    "register_rule_type", "rule_types", "rule_spec", "RULE_SPECS",
    "CHECK_FUNCTIONS", "RuleSpec", "DATA_TYPE_FAMILIES",
    # structured results
    "RuleResult", "DatasetQuality", "QualityReport", "build_rule_results",
    "build_dataset_quality",
    # quality reports
    "quality_outcome_to_markdown", "quality_stem",
    "write_quality_report_files",
]
