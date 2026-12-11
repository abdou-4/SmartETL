"""Connector resolver access for the interface.

The interface NEVER hardcodes connector types: every source/destination
resolution goes through the shared registries, resolved AT CALL TIME (not
import time) so tests and integrations can patch
``app.get_source_connector`` / ``app.get_destination_connector`` and the
whole interface follows. Keep using these module attributes instead of
``from connectors.registry import get_source_connector`` static bindings.
"""

from __future__ import annotations

from connectors import (DESTINATION_CONNECTORS, SOURCE_CONNECTORS,
                        get_destination_connector, get_source_connector)

__all__ = ["DESTINATION_CONNECTORS", "SOURCE_CONNECTORS",
           "get_destination_connector", "get_source_connector"]
