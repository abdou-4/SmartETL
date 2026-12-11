"""Compatibility facade for :mod:`core.state.watermarks`.

The persistent watermark state store moved to
``core/state/watermarks.py`` in the Phase 2 architecture refactor. This
module keeps every historical import path working -
``from state_store import WatermarkStore`` still resolves to the same
class. New code should import from ``core.state.watermarks``.
"""

from __future__ import annotations

from core.state.watermarks import (StateStoreError, WatermarkStore,
                                   decode_watermark, encode_watermark)

__all__ = ["WatermarkStore", "StateStoreError", "encode_watermark",
           "decode_watermark"]
