"""Execution event plumbing.

``ProgressCallback`` is the optional callback the Streamlit interface
passes to :func:`core.engine.execution.run`; the CLI never passes one.
``_emit`` forwards one event dictionary to the callback, if any.
"""

from __future__ import annotations

from typing import Callable

# Optional callback used by the visual interface (app.py): it receives one
# small dictionary per execution event, e.g. {"stage": "extract",
# "source": "clients_mysql", "status": "success", "records": 3}. The CLI never
# passes one, so its behaviour is unchanged.
ProgressCallback = Callable[[dict], None]

def _emit(progress: ProgressCallback | None, event: dict) -> None:
    """Forward one execution event to the optional progress callback, if any."""
    if progress is not None:
        progress(event)
