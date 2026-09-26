"""Optional native fast path (the ``eu5gameparser-native`` Rust extension in ``native/``).

Each native function mirrors a pure-Python one exactly; without the extension, or with
``EU5_PARSER_NATIVE=0``, the pure-Python code runs. Callers read ``native`` at call time, so tests and
benchmarks can switch paths by assigning it.
"""

from __future__ import annotations

import os
from types import ModuleType

native: ModuleType | None = None
if os.environ.get("EU5_PARSER_NATIVE", "1") != "0":
    try:
        import eu5gameparser_native as native  # type: ignore[import-not-found, no-redef]
    except ImportError:
        native = None
