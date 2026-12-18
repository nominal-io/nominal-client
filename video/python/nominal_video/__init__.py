"""Deprecated: use nominal.video. The nominal_video import will be removed by March 7, 2027."""

import warnings

warnings.warn(
    "Deprecated: use nominal.video. The nominal_video import will be removed by March 7, 2027.",
    FutureWarning,
    stacklevel=2,
)

from .nominal_video import *
from .nominal_video import __all__ as __all__
