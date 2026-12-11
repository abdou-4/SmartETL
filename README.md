# SmartETL

**A local-first ETL application with a command-line interface and a Streamlit UI, powered by one shared engine.**

SmartETL extracts data from files and databases, applies configurable transformations and quality checks, then loads the result into database tables or files. Pipelines are defined in YAML and can be run from the CLI or managed through the web interface.

[![License: GPL-3.0-only](https://img.shields.io/badge/License-GPL--3.0--only-blue.svg)](LICENSE)

## Features

- **Multiple sources:** MySQL, PostgreSQL, SQLite, MongoDB, CSV, JSON, Excel and Parquet.
- **Multiple destinations:** PostgreSQL, SQLite, DuckDB and Parquet. A pipeline can load to more than one destination.
- **Transformations:** select columns, rename columns, trim text, lowercase text, deduplicate rows, filter rows and add columns.
- **Single-pipeline and multi-flow configurations:** keep an existing single-pipeline YAML file or organize independent flows in one project.
- **Data profiling and quality:** deterministic metrics, configurable rules, before/after comparisons and JSON/Markdown reports.
- **Advanced execution:** batch processing, supported incremental extraction with watermarks, upsert loading, bounded retries and recovery.
- **Metadata-driven interface:** connector and transformation forms are generated from the registered component metadata.
- **Optional AI assistance:** Gemini, Groq and OpenRouter integrations for schema mapping, transformation recommendations and data-quality assistance. AI is disabled by default and suggestions require human approval.
- **One engine:** CLI and Streamlit use the same configuration validation, connector implementations and ETL execution path.

## Quick start

### Requirements

- Python **3.13** (the project pins this in `.python-version`).
- [`uv`](https://docs.astral.sh/uv/) for environment and dependency management.
- A database only when the configuration you want to run uses one. The local CSV-to-Parquet example below needs no database server.

### 1. Get the project

Clone the repository from GitHub, then enter its directory:

```bash
git clone <repository-url>
cd SmartETL
```

### 2. Install dependencies

```bash
uv sync
```

`uv` creates `.venv/` and installs the versions recorded in `uv.lock`. Use `uv run` for project commands; activating the virtual environment manually is not required.

### 3. Create a local CSV-to-Parquet pipeline

This small example uses local files only. Create `quickstart.csv` in the project root:

```csv
name,email
 Alice ,ALICE@example.com
 Bob ,BOB@example.com
```

Create `quickstart.yaml` beside it:

```yaml
pipeline:
  name: local_quickstart
  sources:
    - name: customers
      type: csv
      path: quickstart.csv
      separator: ","

  transforms:
    - step: trim
      columns: [name, email]
    - step: lower
      columns: [email]

  target:
    type: parquet
    path: outputs/customers.parquet
    mode: overwrite
```

Validate the configuration, then run it:

```bash
uv run python etl.py validate-config --config quickstart.yaml
uv run python etl.py run --config quickstart.yaml --confirm-overwrite
```

The Parquet destination supports `overwrite` mode. The CLI requires `--confirm-overwrite` for every Parquet overwrite run, acknowledging that the output file is replaced when it already exists. The destination creates its parent directory when needed.

To inspect the source or generate a profile report:

```bash
uv run python etl.py inspect-source --config quickstart.yaml --source customers --limit 10
uv run python etl.py profile --config quickstart.yaml --format both
```

### 4. Start the Streamlit interface

```bash
uv run streamlit run app.py
```

Open the local URL printed by Streamlit (normally `http://localhost:8501`). In **Project Settings**, explicitly open `quickstart.yaml` to use the example you just created. Project Settings validates a configuration before switching to it and does not rewrite the file.

## The Streamlit interface

The sidebar groups the current pages by task:

| Section | Page | Purpose |
|---|---|---|
| Overview | **Pipeline Overview** | View the active pipeline or flow summary, source/transform/destination information and execution results. It also retains the run control for legacy single-pipeline configurations. |
| Overview | **Runs & Activity** | Run a pipeline or selected flows, confirm destructive loading modes, follow live progress and review completed runs from the current browser session. |
| Pipelines | **Flow Editor** | Create, rename, duplicate and remove flows; assign connections; configure transformations, loading modes and execution options. Saving validates and writes configuration; it does not execute a pipeline. |
| Pipelines | **Data Quality** | Run deterministic profiling and quality checks, inspect findings and compare raw and transformed data. Optional AI quality assistance is also available here. |
| Connections | **Connections** | Manage source and destination connections using metadata-generated forms. Test connections where supported, preview sources and inspect configured data sources. |
| AI | **AI Settings** | Enable or disable AI, configure providers and API keys, test provider connections and inspect usage. |
| AI Assistance | **AI Schema Mapping** | Generate mapping suggestions for human review before saving. |
| AI Assistance | **AI Transformation Assistant** | Request transformation recommendations, inspect a dry-run preview and explicitly approve any saved changes. |
| Project | **Project Settings** | Select and open an existing YAML configuration for the current session. |

The active configuration is shown in the sidebar. Project Settings only offers:

- YAML files directly in the SmartETL project root (for example, `config.yaml`); and
- YAML files inside `examples/`, including nested example folders.

Files in other project directories (such as `docs/` or `tests/`) are not selectable configurations. The page checks resolved paths and does not follow symlinked directories when discovering examples. Selecting a file does not switch projects: the user must press **Open configuration**. The configuration is loaded and validated before activation. A successful switch clears project-dependent UI state so one project's runs, profiles and drafts are not shown under another project.

## Sources and destinations

### Source connectors

| Connector | Configuration typically includes |
|---|---|
| MySQL | SQLAlchemy DSN and SQL query or table selection |
| PostgreSQL | SQLAlchemy DSN and SQL query or table selection |
| SQLite | Database file and table/query settings |
| MongoDB | URI, database and collection/query settings |
| CSV | File path and delimiter/options |
| JSON | File path and JSON / JSON Lines options |
| Excel | Workbook path and sheet selection |
| Parquet | File path |

### Destination connectors

| Connector | Supported loading modes |
|---|---|
| PostgreSQL | Append, refresh and upsert |
| SQLite | Append, refresh and upsert |
| DuckDB | Append, refresh and upsert |
| Parquet | Overwrite |

The interface reads connector names, field definitions, defaults, required/optional status, sensitive-field handling and supported capabilities from the discovery metadata. Adding a registered connector does not require a connector-specific form to be written into the UI.

Connection tests are shown only where the connector implements that operation. Source previews are bounded and read-only; previewing a source does not execute the ETL pipeline or write to a destination.

## Configuration and environment variables

Pipeline configuration is YAML. The shipped `config.yaml` is the original integration example: it reads from a MySQL `clients` table and a local `clients.csv` file, applies transformations, and writes to a PostgreSQL `dim_clients` table. It therefore requires the matching database objects and connection strings before it can be run.

For a local-only start, use the CSV-to-Parquet `quickstart.yaml` above. File paths in a configuration are resolved relative to the directory containing that YAML file, not the terminal's current working directory.

### `.env` file

SmartETL creates a project-root `.env` file with placeholder values on first use if one does not exist. Edit that file and replace placeholders for the connectors used by your configuration. The file is loaded automatically by the CLI and Streamlit interface; you do not need to run `source .env`.

Common variables include:

```dotenv
MYSQL_DSN=mysql+pymysql://USER:PASSWORD@HOST:3306/DATABASE
POSTGRES_DSN=postgresql+psycopg2://USER:PASSWORD@HOST:5432/DATABASE
MONGODB_URI=mongodb://USER:PASSWORD@HOST:27017/DATABASE
```

A PostgreSQL source can use its own DSN variable if your configuration refers to one. The University Data Warehouse example uses `UNIV_MYSQL_DSN`, `UNIV_MONGO_URI` and `UNIV_POSTGRES_DSN`; see [`examples/university_dw/README.md`](examples/university_dw/README.md) for the exact setup and source requirements.

Variables already exported in the shell take precedence over values in `.env`. The file is ignored by Git. **Never commit `.env`, database passwords or API keys.** Keep `.env.example` as a placeholder-only reference.

### Default `config.yaml` database objects

The shipped starter configuration expects a MySQL source table named `clients` and a PostgreSQL destination table named `dim_clients`. The destination table must exist before running this example unless its connector configuration explicitly enables creation.

Example source table:

```sql
CREATE TABLE clients (
    id    INT PRIMARY KEY,
    nom   VARCHAR(100) NOT NULL,
    email VARCHAR(150) NOT NULL,
    ville VARCHAR(100)
);
```

Example PostgreSQL destination table:

```sql
CREATE TABLE dim_clients (
    client_id   INTEGER PRIMARY KEY,
    nom_complet VARCHAR(100) NOT NULL,
    email       VARCHAR(150) NOT NULL,
    ville       VARCHAR(100)
);
```

The shipped configuration maps the source `id` column to the destination `client_id` column. Use your own credentials and database names in `.env`.

## CLI reference

All commands are run from the project root using `uv run python etl.py`. Each command accepts `--config FILE`; the default is `config.yaml`.

### Validate a configuration

```bash
uv run python etl.py validate-config --config config.yaml
```

Validation checks the YAML structure, registered connectors, transformations and configuration rules. It does not connect to source or destination databases.

### Run a pipeline or flow

```bash
# Run the configured pipeline / all flows
uv run python etl.py run --config config.yaml

# Run one named flow from a multi-flow configuration
uv run python etl.py run --config examples/university_dw/university_dw.yaml --flow students_mathematiques --confirm-refresh

# Override the configured batch size
uv run python etl.py run --config config.yaml --batch-size 500

# Refresh a database destination (explicit destructive confirmation required)
uv run python etl.py run --config config.yaml --load-mode refresh --confirm-refresh

# Overwrite a Parquet output file (explicit confirmation required)
uv run python etl.py run --config quickstart.yaml --confirm-overwrite
```

Multi-flow configurations run their selected flows sequentially in configured order. Without `--flow`, all configured flows are run. Destination-specific supported loading modes are validated; the `--load-mode` override does not make an unsupported mode available for a connector.

- `append` adds records without deleting existing destination content.
- `refresh` replaces the destination table content; the CLI requires `--confirm-refresh`.
- `upsert` inserts or updates using configured key columns.
- `overwrite` is used by the Parquet destination to replace the output file; the CLI requires `--confirm-overwrite`.

The Streamlit run controls apply the corresponding explicit confirmation for `refresh` and `overwrite`. Upsert requires valid key columns but does not use the refresh/overwrite confirmation checkbox.

### Profile data

```bash
uv run python etl.py profile --config config.yaml --format both
uv run python etl.py profile --config config.yaml --source clients_csv --format markdown
uv run python etl.py profile --config examples/university_dw/university_dw.yaml --flow notes_mathematiques
```

Profiling is read-only. Reports are written under `reports/` by default with timestamped names; use `--output-dir DIR` to choose another location. Supported formats are `json`, `markdown` and `both`.

### Run configured quality checks

```bash
uv run python etl.py quality-check --config config.yaml
uv run python etl.py quality-check --config config.yaml --stage transformed
uv run python etl.py quality-check --config config.yaml --source clients_csv --no-report
```

Quality checks are read-only: they extract and analyze the selected data but do not load into a destination. `--stage` accepts `raw`, `combined` or `transformed`; `--flow NAME` selects a flow in a multi-flow configuration. Reports are written under `reports/` unless `--no-report` is supplied. Error-severity rule failures produce a non-zero exit code; warning and info findings are reported without failing the command.

### Inspect one configured source

```bash
uv run python etl.py inspect-source --config config.yaml --source clients_csv --limit 10
```

Use `--flow NAME` when a multi-flow configuration contains the selected source name within a flow. Source inspection is read-only and limits the preview to the requested number of records.

For the complete option list:

```bash
uv run python etl.py --help
uv run python etl.py run --help
uv run python etl.py profile --help
uv run python etl.py quality-check --help
```

## Transformations

The built-in transformations are registered centrally and can be discovered by the editor:

| Step | Purpose |
|---|---|
| `select_columns` | Keep a selected set of columns. |
| `rename` | Rename columns using a mapping. |
| `trim` | Remove leading/trailing whitespace from selected text columns. |
| `lower` | Convert selected text values to lowercase. |
| `deduplicate` | Remove duplicate rows, optionally using a subset of columns. |
| `filter` | Keep rows matching a configured value condition. |
| `add_column` | Add a column with a configured value. |

Transformations execute in the order defined in YAML. Their parameter forms and constraints are described by `TransformMetadata` and `TransformParam`; the Flow Editor uses these descriptors rather than maintaining a separate hardcoded list. Batch-safety metadata is derived from the transformation registry and indicates whether a step can be applied independently to batches.

## Profiling and data quality

SmartETL's profiling and quality checks are deterministic. Depending on the configured dataset and rules, reports can include:

- row and column counts, data types, missing values and duplicate information;
- per-column statistics and categorical summaries;
- configured checks such as not-null, uniqueness, email format, minimum values, data types, duplicate rows and whitespace conditions;
- findings grouped by severity (`error`, `warning`, `info`);
- raw-versus-transformed comparisons.

Quality rules can run in report-only mode or, when configured for it, use an error-severity quality gate before destination loading. The quality engine does not silently change source data or apply suggested corrections.

## Optional AI assistance

AI functionality is **disabled by default**. Core extraction, transformation, validation, profiling, quality checks and loading do not require an AI provider or API key.

The AI Settings page supports these API providers:

- Google Gemini
- Groq
- OpenRouter

Configure provider API keys through AI Settings or the corresponding environment variables (`GEMINI_API_KEY`, `GROQ_API_KEY`, `OPENROUTER_API_KEY`). Keys are stored locally in the project environment configuration and are not displayed back in the interface.

The optional assistants can help with schema mapping, transformation recommendations and quality-finding analysis. AI output is validated by deterministic application rules and presented for human review. Suggestions are not silently saved or executed, and AI does not replace the ETL engine.

Using a hosted AI provider sends the request data selected by the relevant assistant to that provider. Do not send confidential or regulated data unless your provider, account and data-handling requirements permit it. Disabling AI prevents assistant requests; the rest of SmartETL remains usable.

## Multi-flow University Data Warehouse example

[`examples/university_dw/`](examples/university_dw/) contains a reusable multi-flow example for a university data warehouse exercise. It combines heterogeneous department sources, stages the extracted records in PostgreSQL and includes SQL assets to populate the warehouse dimensions and facts.

The example has 16 configured flows and is handled by the same generic engine, Connections page, Flow Editor and Runs & Activity page as other projects. It is not a separate University-specific product feature. Its SQL scripts perform warehouse dimension/fact construction and surrogate-key resolution; SmartETL stages the source data and does not execute those SQL scripts automatically.

Start with its dedicated guide for prerequisites, environment variables, source setup, flow commands, SQL execution order and validation checks: [`examples/university_dw/README.md`](examples/university_dw/README.md).

## Run history and logs

**SmartETL does not persist structured run history.** The Runs & Activity page shows a bounded list of completed runs from the current browser session (up to the most recent 20). It is cleared when the application session resets or the active project changes, and it disappears with the browser session. There is no run-history database, durable run-history service or audit-log interface.

Operational logs are written under `logs/` for diagnostics. They are not a structured run-history store and do not replace an audit system.

## Tests

Install the development dependencies with `uv sync`, then run:

```bash
uv run pytest -q
```

The test suite includes offline tests for connectors, configuration, transformations, profiling, quality, AI services and Streamlit pages. Database integration tests that require external PostgreSQL/MySQL test DSNs are skipped when those environment variables are not configured. Only point integration-test variables at dedicated test databases: integration tests can perform destructive refresh operations on their test tables. Before opening a pull request, run the full suite and include the command and result in the PR description.

## Project layout

```text
SmartETL/
├── ai/                  # Optional AI providers and assistant services
├── connectors/          # Source and destination connector contracts/registries
│   ├── sources/
│   └── destinations/
├── core/
│   ├── configuration/   # YAML loading, validation, mutators, backups
│   ├── discovery.py     # Unified connector/transformation discovery API
│   └── engine/          # The shared ETL engine and CLI implementation
├── examples/
│   └── university_dw/   # Generic multi-flow warehouse example
├── profiling/           # Deterministic profiling and quality checks
├── transformations/     # Transformation registry and metadata
├── ui/
│   ├── components/      # Reusable Streamlit components
│   ├── pages/           # Overview, connections, flow editor, runs, quality, AI, project
│   └── services/        # Shared UI services
├── tests/               # Automated test suite
├── app.py               # Streamlit entry point / compatibility facade
├── etl.py               # CLI entry point / compatibility facade
├── config.yaml          # Shipped starter configuration
├── pyproject.toml        # Project metadata and dependencies
└── uv.lock              # Locked dependency versions
```

## Developer documentation

- [`docs/PHASE2_REFACTOR.md`](docs/PHASE2_REFACTOR.md) — architecture split and compatibility facades.
- [`docs/PHASE3_EXTENSIBILITY.md`](docs/PHASE3_EXTENSIBILITY.md) — connector metadata, transformation metadata, discovery and configuration versioning.
- [`docs/DEVELOPER_GUIDE.md`](docs/DEVELOPER_GUIDE.md) — how to add a connector or transformation.

The core engine, connectors, configuration system, profiling package and AI services do not depend on Streamlit. The UI is a client of their public APIs, not a second implementation of ETL behavior.

## Troubleshooting

**A database connection fails**

- Check that the database server is reachable and the DSN points to the correct host, port and database.
- Check that the environment variable referenced in YAML exists in `.env` or the shell.
- Confirm the database user has the required read or write permissions.
- Do not paste passwords or full DSNs into public issues or logs.

**A configuration fails validation**

- Run `uv run python etl.py validate-config --config PATH`.
- Check connector-specific required fields, transformation parameters and destination-supported loading modes.
- Validation does not connect to the databases; a valid configuration does not guarantee that a server is reachable.

**A destructive run is blocked**

- `refresh` requires an explicit confirmation because it replaces destination table contents.
- Parquet `overwrite` requires confirmation because it replaces the output file.
- `upsert` requires key columns but does not use the refresh/overwrite confirmation checkbox.

**Streamlit does not start**

- Run commands from the project root with `uv run streamlit run app.py`.
- Confirm that `uv sync` completed successfully and Python 3.13 is available.
- If port 8501 is already in use, choose another port with `--server.port`, for example `uv run streamlit run app.py --server.port 8502`.

## License

SmartETL is licensed under the **GNU General Public License v3.0 only** (`GPL-3.0-only`). See [`LICENSE`](LICENSE).
