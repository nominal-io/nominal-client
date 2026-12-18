"""Deprecated: use nominal.video. The nominal_video import will be removed by March 7, 2027."""

import sys
from typing import final

from nominal import video as _video
from nominal.video import __all__ as __all__

if sys.version_info >= (3, 13):
    from warnings import deprecated
else:
    from typing_extensions import deprecated

# The runtime shim re-exports the native classes. These stub-only subclasses
# let editors deprecate each legacy name and inherit the canonical signatures.
@deprecated("Use nominal.video.Codec. The nominal_video import will be removed by March 7, 2027.")
class Codec(_video.Codec): ...

@deprecated("Use nominal.video.Crop. The nominal_video import will be removed by March 7, 2027.")
class Crop(_video.Crop): ...

@deprecated("Use nominal.video.EncodedFrame. The nominal_video import will be removed by March 7, 2027.")
class EncodedFrame(_video.EncodedFrame): ...

@deprecated("Use nominal.video.EncoderProfile. The nominal_video import will be removed by March 7, 2027.")
class EncoderProfile(_video.EncoderProfile): ...

@deprecated("Use nominal.video.FlipMode. The nominal_video import will be removed by March 7, 2027.")
class FlipMode(_video.FlipMode): ...

@deprecated("Use nominal.video.Frame. The nominal_video import will be removed by March 7, 2027.")
class Frame(_video.Frame): ...

@deprecated("Use nominal.video.ImageFormat. The nominal_video import will be removed by March 7, 2027.")
class ImageFormat(_video.ImageFormat): ...

@deprecated("Use nominal.video.ReconnectOptions. The nominal_video import will be removed by March 7, 2027.")
class ReconnectOptions(_video.ReconnectOptions): ...

@deprecated("Use nominal.video.Sink. The nominal_video import will be removed by March 7, 2027.")
class Sink(_video.Sink): ...

@deprecated("Use nominal.video.Src. The nominal_video import will be removed by March 7, 2027.")
class Src(_video.Src): ...

@deprecated("Use nominal.video.Stream. The nominal_video import will be removed by March 7, 2027.")
@final
class Stream(_video.Stream):  # type: ignore[misc]  # pyright: ignore[reportGeneralTypeIssues]
    ...

@deprecated("Use nominal.video.StreamOptions. The nominal_video import will be removed by March 7, 2027.")
class StreamOptions(_video.StreamOptions): ...

@deprecated("Use nominal.video.h264_encoder. The nominal_video import will be removed by March 7, 2027.")
def h264_encoder() -> str: ...
