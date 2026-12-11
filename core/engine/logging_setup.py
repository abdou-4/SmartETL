"""Engine logging: ``logs/etl.log`` gets every detail, the console only
warnings and errors. Handlers are installed once; calling
:func:`setup_logging` twice never duplicates them.
"""

from __future__ import annotations

import logging
import sys

from core.engine.settings import (  # noqa: F401
    LOG_DIR,
    LOG_FILE,
)

# Logger shared by every function. Handlers are installed by setup_logging().
log = logging.getLogger("smartetl")

def setup_logging() -> logging.Logger:
    """Log every detail to logs/etl.log and only warnings/errors to the console.

    The logs directory is created automatically. Calling this function twice
    (for example in tests) does not duplicate the handlers.
    """
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    if log.handlers:  # already configured
        return log

    log.setLevel(logging.DEBUG)

    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s | %(levelname)-8s | %(message)s",
                          datefmt="%Y-%m-%d %H:%M:%S")
    )

    console_handler = logging.StreamHandler(sys.stderr)
    console_handler.setLevel(logging.WARNING)
    console_handler.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))

    log.addHandler(file_handler)
    log.addHandler(console_handler)
    log.propagate = False
    return log
