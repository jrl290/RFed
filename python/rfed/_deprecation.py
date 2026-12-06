"""The warning a name kept from `rfed` 0.2.0 gives when it is used.

`rfed` 0.2.0 named some things differently from this package. Those names
still work, each with a DeprecationWarning, and they go in the next major
version.
"""

import warnings


def renamed(old, new, stacklevel=3):
    """Warn that `old` is the 0.2.0 name of `new`."""
    warnings.warn(f"{old} is the name rfed 0.2.0 used; use {new}, since {old} goes in the next major version",
                  DeprecationWarning, stacklevel=stacklevel)
