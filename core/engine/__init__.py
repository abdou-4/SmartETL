"""The SmartETL ETL engine, split by responsibility.

- ``settings``        - engine-wide settings and registry-derived constants
- ``events``          - the optional progress-callback plumbing
- ``logging_setup``   - ``logs/etl.log`` / console logging
- ``config_loading``  - YAML loading + ``${VAR}`` expansion
- ``validation``      - the ONE authoritative configuration validator
- ``extraction``      - source extraction + incremental watermarks
- ``quality_gate``    - pre-load quality gate (incremental runs)
- ``load_modes``      - loading modes + destructive-load confirmations
- ``execution``       - run / batch / multi-destination / multi-flow engine
- ``profiling_runner``- read-only profiling, quality-check and dry-run runs
- ``reporting``       - terminal rendering of results
- ``cli``             - the command line interface (``python etl.py``)

``etl.py`` (project root) is the thin compatibility facade that re-exports
this package's public API; existing callers keep importing ``etl``.
"""
