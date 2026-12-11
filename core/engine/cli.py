"""The SmartETL command line interface.

``python etl.py run|validate-config|profile|quality-check|inspect-source``.
This module is the only place that parses arguments and prints results;
all real work is delegated to the engine modules - there is no second
ETL implementation.
"""

from __future__ import annotations

import argparse
import sys
import traceback
# Phase 2: the Data Profiling and Quality Engine lives in the profiling/
# package - pure pandas, deterministic, no database access and no Streamlit.
# etl.py orchestrates it with the existing extractors and transformers; the
# profiling package never imports etl, so there is no import cycle.
from profiling import failed_error_rules

# Phase 3.1: the connector architecture. The source and destination
# implementations (and the generic SQLAlchemy helpers) moved into the
# connectors/ package; this engine resolves them through the registries.
# The public function names are re-exported below so every existing caller
# (tests, app.py) keeps working unchanged.
from connectors.base import ETLError
from connectors.database import sanitize_connection_error, sanitize_error_text

from core.engine.config_loading import (  # noqa: F401
    load_config,
)

from core.engine.logging_setup import (  # noqa: F401
    log,
)

from core.engine.profiling_runner import (  # noqa: F401
    PROFILE_REPORT_FORMATS,
)

from core.engine.reporting import (  # noqa: F401
    _describe_config,
)

from core.engine.settings import (  # noqa: F401
    SUPPORTED_LOAD_MODES,
)

from core.engine.validation import (  # noqa: F401
    validate_config,
)

import core.environment as environment  # noqa: F401
import core.engine.execution as execution  # noqa: F401
import core.engine.logging_setup as logging_setup  # noqa: F401
import core.engine.profiling_runner as profiling_runner  # noqa: F401
import core.engine.reporting as reporting  # noqa: F401

def build_parser() -> argparse.ArgumentParser:
    """Build the argparse parser with helpful help text."""
    parser = argparse.ArgumentParser(
        prog="etl.py",
        description="SmartETL - a local-first ETL application: a CLI and a "
                    "Streamlit interface over one engine, multiple source "
                    "and destination connectors, configurable transforms, "
                    "deterministic data profiling/quality checks, "
                    "batch/incremental processing, and optional "
                    "human-reviewed AI assistance.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  uv run python etl.py run --config config.yaml\n"
            "  uv run python etl.py run --config config.yaml --load-mode refresh "
            "--confirm-refresh\n"
            "  uv run python etl.py run --config config.yaml --flow "
            "load_students\n"
            "  uv run python etl.py validate-config --config config.yaml\n"
            "  uv run python etl.py profile --config config.yaml [--source NAME] "
            "[--flow FLOW_NAME] [--format json|markdown|both]\n"
            "  uv run python etl.py quality-check --config config.yaml\n"
            "  uv run python etl.py quality-check --config config.yaml "
            "--stage transformed\n"
            "  uv run python etl.py quality-check --config config.yaml "
            "--source clients_csv\n"
            "  uv run python etl.py inspect-source --config config.yaml --source "
            "customers_json [--flow FLOW_NAME]\n"
            "\n"
            "Multi-Flow configurations ('pipeline.flows', Phases B/C/D):\n"
            "  run executes every configured flow SEQUENTIALLY, each with its "
            "own\n  destinations, modes and execution settings; --flow "
            "restricts run,\n  profile, quality-check and inspect-source to "
            "ONE named flow.\n  Unknown flow names fail BEFORE any extraction; "
            "without --flow the\n  analysis commands refuse a Multi-Flow "
            "configuration (they never\n  mix flows). Destructive loads are "
            "confirmed per selected flow only.\n"
            "\n"
            "Profiling, quality checks and source inspection (Phases 2 / 3.2) "
            "are\n"
            "read-only: they never modify any source and never load anything "
            "into\n"
            "any configured destination.\n"
            "quality-check exit code: 0 when every error-severity rule passes;\n"
            "1 when an error-severity rule fails. Warnings never fail.\n"
            "\n"
            "Loading modes (declared per destination connector):\n"
            "  append          insert the records, never delete anything "
            "(default of the\n                  tabular destinations; TP default)\n"
            "  refresh         replace the table content in one transaction; "
            "needs\n                  --confirm-refresh (PostgreSQL, SQLite, "
            "DuckDB)\n"
            "  upsert          insert new records, UPDATE existing ones by "
            "key\n                  (PostgreSQL, SQLite, DuckDB - the key "
            "columns must match\n                  a primary key / unique "
            "constraint; --key handling via\n                  "
            "target.key_columns in config.yaml)\n"
            "  overwrite       replace the whole output file; needs "
            "--confirm-overwrite\n                  (Parquet - the only mode "
            "it supports)\n"
            "\n"
            "Phase 3.4 execution options (config.yaml 'pipeline.execution'):\n"
            "  batch           stream the dataset in bounded batches "
            "(--batch-size\n                  overrides it on the CLI)\n"
            "  retries         bounded retry with exponential backoff for "
            "TRANSIENT\n                  failures (never for configuration, "
            "SQL or constraint errors;\n                  append loads are "
            "never retried - a retry could duplicate\n                  "
            "committed records)\n"
            "  incremental     per-source watermark extraction (MySQL, "
            "PostgreSQL,\n                  SQLite); the watermark state lives "
            "in\n                  state/watermarks.json and is updated only "
            "after the\n                  destination load committed\n"
            "\n"
            "Destinations (Phase 3.3): PostgreSQL (schemas, append/refresh), "
            "SQLite\nand DuckDB files (append/refresh), Parquet files "
            "(overwrite). Change the\ndestination in config.yaml or directly "
            "in the Streamlit Pipeline\nConfiguration page - the YAML file "
            "stays the source of truth.\n"
            "Environment variables used by the configuration:\n"
            "  MYSQL_DSN            SQLAlchemy URL of the MySQL source\n"
            "  POSTGRES_DSN         SQLAlchemy URL of the PostgreSQL target\n"
            "  POSTGRES_SOURCE_DSN  optional: DSN of a PostgreSQL SOURCE "
            "(Phase 3.2)\n"
            "  MONGODB_URI          optional: URI of a MongoDB SOURCE "
            "(read-only)\n"
        ),
    )
    subparsers = parser.add_subparsers(
        dest="command",
        required=True,
        metavar="{run,validate-config,profile,quality-check,inspect-source}",
    )

    run_parser = subparsers.add_parser(
        "run", help="Run the pipeline: extract, transform and load."
    )
    run_parser.add_argument(
        "--config", default="config.yaml", metavar="FILE",
        help="Path to the YAML configuration file (default: config.yaml).",
    )
    run_parser.add_argument(
        "--load-mode", choices=sorted(SUPPORTED_LOAD_MODES), default=None,
        metavar="MODE",
        help="Override 'target.mode' from the YAML: 'append' inserts without "
             "deleting, 'refresh' replaces the table content in one "
             "transaction (default: the mode from the YAML).",
    )
    run_parser.add_argument(
        "--confirm-refresh", action="store_true",
        help="Required with --load-mode refresh: confirms that the current "
             "content of the destination table may be deleted.",
    )
    run_parser.add_argument(
        "--confirm-overwrite", action="store_true",
        help="Required when the destination is Parquet (mode overwrite): "
             "confirms that the whole output file may be replaced.",
    )
    run_parser.add_argument(
        "--batch-size", type=int, default=None, metavar="N",
        help="Process the dataset in batches of N records instead of one "
             "full DataFrame (Phase 3.4). Implies 'execution.batch.enabled' "
             "and overrides the configured batch size. Default: the YAML "
             "configuration (batch processing disabled by default).",
    )
    run_parser.add_argument(
        "--flow", default=None, metavar="FLOW_NAME",
        help="Multi-Flow configurations (Phase B/C): run ONLY the named "
             "flow instead of every flow (sequential, configured order; "
             "the flow name is case-sensitive). Without --flow every "
             "configured flow runs, each with its own loading mode, batch "
             "and incremental settings. A legacy single-pipeline "
             "configuration ignores --flow (its one implicit flow is named "
             "after the pipeline). An unknown name fails BEFORE any "
             "extraction.",
    )

    validate_parser = subparsers.add_parser(
        "validate-config", help="Check the configuration without touching any database."
    )
    validate_parser.add_argument(
        "--config", default="config.yaml", metavar="FILE",
        help="Path to the YAML configuration file (default: config.yaml).",
    )

    profile_parser = subparsers.add_parser(
        "profile",
        help="Profile the configured sources and the transformed output "
             "(read-only).",
    )
    profile_parser.add_argument(
        "--config", default="config.yaml", metavar="FILE",
        help="Path to the YAML configuration file (default: config.yaml).",
    )
    profile_parser.add_argument(
        "--source", default=None, metavar="NAME",
        help="Profile a single configured source by name (default: profile "
             "every source, the combined raw data and the transformed output).",
    )
    profile_parser.add_argument(
        "--format", choices=["json", "markdown", "both"], default="both",
        help="Report file format written under reports/ (default: both).",
    )
    profile_parser.add_argument(
        "--output-dir", default="reports", metavar="DIR",
        help="Directory for the report files (default: reports/ in the "
             "project root). Timestamped filenames, nothing is overwritten.",
    )
    profile_parser.add_argument(
        "--flow", default=None, metavar="FLOW_NAME",
        help="Multi-Flow configurations: profile ONLY the named flow - its "
             "sources and its transformed result (required for "
             "'pipeline.flows' configurations; the flow name must exist or "
             "nothing is read). Ignored by legacy single-pipeline "
             "configurations.",
    )

    quality_parser = subparsers.add_parser(
        "quality-check",
        help="Run the configured quality rules against the pipeline data "
             "(read-only).",
    )
    quality_parser.add_argument(
        "--config", default="config.yaml", metavar="FILE",
        help="Path to the YAML configuration file (default: config.yaml).",
    )
    quality_parser.add_argument(
        "--stage", choices=["raw", "combined", "transformed"], default="raw",
        help="Which dataset the rules check: 'raw' or 'combined' = the "
             "combined source data before transformations (default; 'raw' "
             "is the historical name), 'transformed' = after the configured "
             "transforms.",
    )
    quality_parser.add_argument(
        "--source", default=None, metavar="NAME",
        help="Check a single configured source by name instead of the "
             "combined data (only rules declared for the 'raw' stage or for "
             "every stage run here). Cannot be combined with --stage "
             "transformed.",
    )
    quality_parser.add_argument(
        "--output-dir", default="reports", metavar="DIR",
        help="Directory for the JSON/Markdown quality reports (default: "
             "reports/ relative to the configuration file). Timestamped "
             "filenames, nothing is overwritten.",
    )
    quality_parser.add_argument(
        "--no-report", action="store_true",
        help="Skip writing the JSON/Markdown report files.",
    )
    quality_parser.add_argument(
        "--flow", default=None, metavar="FLOW_NAME",
        help="Multi-Flow configurations: check ONLY the named flow's data "
             "(required for 'pipeline.flows' configurations; the quality "
             "rules themselves stay project-level and judge the selected "
             "flow). Ignored by legacy single-pipeline configurations.",
    )

    inspect_parser = subparsers.add_parser(
        "inspect-source",
        help="Inspect ONE configured source through its connector "
             "(read-only).",
    )
    inspect_parser.add_argument(
        "--config", default="config.yaml", metavar="FILE",
        help="Path to the YAML configuration file (default: config.yaml).",
    )
    inspect_parser.add_argument(
        "--source", required=True, metavar="NAME",
        help="Name of the configured source to inspect, exactly as it is "
             "written in config.yaml.",
    )
    inspect_parser.add_argument(
        "--flow", default=None, metavar="FLOW_NAME",
        help="Multi-Flow configurations: resolve --source INSIDE the named "
             "flow (two flows may reuse one source name; required when the "
             "configuration defines flows). Ignored by legacy "
             "single-pipeline configurations.",
    )
    inspect_parser.add_argument(
        "--limit", type=int, default=10, metavar="N",
        help="Maximum number of preview records to show (default: 10).",
    )
    return parser

def main(argv: list[str] | None = None) -> int:
    """CLI entry point. Returns the process exit code (0 = success)."""
    # Create <project root>/.env when it is missing (placeholder credentials),
    # then load it, before the configuration (and its ${MYSQL_DSN} /
    # ${POSTGRES_DSN} placeholders) is read. Exported variables keep
    # precedence (override=False) and no credential value is ever logged.
    environment.ensure_project_env()
    environment.load_project_env()

    args = build_parser().parse_args(argv)
    logging_setup.setup_logging()

    try:
        if args.command == "validate-config":
            config = validate_config(load_config(args.config), args.config)
            print(_describe_config(config))
            print("\nConfiguration is valid.")
            log.info("Configuration %s validated successfully", args.config)
            return 0

        if args.command == "profile":
            formats = {"json": ("json",), "markdown": ("markdown",),
                       "both": PROFILE_REPORT_FORMATS}[args.format]
            report = profiling_runner.profile_pipeline(
                args.config, source_name=args.source,
                output_dir=args.output_dir, formats=formats,
                flow=args.flow)
            reporting._print_profile_summary(report)
            return 0

        if args.command == "quality-check":
            outcome = profiling_runner.quality_check_pipeline(
                args.config, stage=args.stage, source_name=args.source,
                write_reports=not args.no_report,
                output_dir=args.output_dir, flow=args.flow)
            reporting._print_quality_results(outcome)
            # Exit code contract: 0 when every error-severity rule passes
            # (or no rule is configured / quality is disabled); 1 when at
            # least one error-severity rule failed or could not be executed.
            # Warnings never fail.
            if not outcome["results"]:
                return 0
            return 0 if not failed_error_rules(outcome["results"]) else 1

        if args.command == "inspect-source":
            inspection = profiling_runner.inspect_source(args.config, args.source,
                                        limit=args.limit, flow=args.flow)
            reporting._print_source_inspection(inspection)
            return 0

        summary = execution.run(args.config, load_mode=args.load_mode,
                      confirm_refresh=args.confirm_refresh,
                      confirm_overwrite=args.confirm_overwrite,
                      batch_size=args.batch_size, flow=args.flow)
        reporting._print_summary(summary)
        # Phase 3.7: a multi-destination run that finished with destination
        # failures returns its summary (so every result can be shown) but
        # exits nonzero - a partial failure is never reported as success.
        return 0 if (summary.get("overall_status") or "success") \
            in {"success", None} else 1

    except ETLError as exc:
        # ETLError messages are built by this project (and their embedded
        # database errors already passed the shared normalizer): the console
        # handler prints 'ERROR: <message>' to stderr unchanged.
        log.error("%s", sanitize_error_text(str(exc)))
        return 1
    except KeyboardInterrupt:
        log.error("Pipeline interrupted by the user")
        return 130
    except BrokenPipeError:
        # The consumer of the terminal output (e.g. `| head`) closed the
        # pipe early: the command itself succeeded.
        return 0
    except Exception as exc:  # pragma: no cover - unexpected failure
        # NEVER log a raw traceback here: an unexpected exception's repr can
        # contain SQL bind parameters, record values or connection strings.
        # The failure site (file, line, function) plus the normalized message
        # keep enough context to investigate without exposing any value.
        log.error("Unexpected error (%s): %s", type(exc).__name__,
                  sanitize_connection_error(str(exc)))
        origin = traceback.extract_tb(sys.exc_info()[2])[-1]
        log.error("Failure site: %s:%d in %s",
                  origin.filename, origin.lineno, origin.name)
        return 1

if __name__ == "__main__":
    sys.exit(main())
