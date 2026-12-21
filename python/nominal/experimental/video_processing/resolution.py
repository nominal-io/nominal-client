from __future__ import annotations

import dataclasses
from typing import Literal, TypeAlias


@dataclasses.dataclass(frozen=True)
class VideoResolution:
    """Width and height limits for video scaling, with optional upscaling."""

    resolution_width: int | None = None
    """Maximum width of the video, in pixels. Unbounded if None.
    NOTE: MUST be divisible by 2.
    """

    resolution_height: int | None = None
    """Maximum height of the video, in pixels. Unbounded if None.
    NOTE: MUST be divisible by 2.
    """

    allow_upscaling: bool = False
    """If true, allow upscaling beyond original resolution (e.g. 1080p -> 4k)"""

    match_orientation: bool = False
    """If true and both limits are set, the larger limit bounds the frame's long side and the smaller limit its
    short side, so portrait and landscape videos keep the same resolution (e.g. a 1080x1920 video fits a
    1920x1080 bound unchanged). Otherwise the width limit always bounds the width. The standard presets set this.
    Rotation metadata is applied before scaling, so the bound applies to the frame as displayed.
    """

    def __post_init__(self) -> None:
        """Validate that provided resolution is valid"""
        if self.resolution_height is not None:
            if self.resolution_height <= 0 or self.resolution_height % 2 != 0:
                raise ValueError(
                    f"Provided resolution height is invalid-- must be positive and even integer"
                    f", received {self.resolution_height}"
                )

        if self.resolution_width is not None:
            if self.resolution_width <= 0 or self.resolution_width % 2 != 0:
                raise ValueError(
                    f"Provided resolution width is invalid-- must be positive and even integer"
                    f", received {self.resolution_width}"
                )

    def scale_factor(self) -> str:
        """Output a video filter flag usable with Ffmpeg to rescale a video to fit within this resolution."""
        # Scale both dimensions by the same factor so the video fits within the requested bounds without
        # distortion. Width is measured in display pixels (iw*sar) so anamorphic sources keep their aspect ratio.
        factor = "1"
        if self.resolution_width is not None and self.resolution_height is not None:
            if self.match_orientation:
                long_side = max(self.resolution_width, self.resolution_height)
                short_side = min(self.resolution_width, self.resolution_height)
                factor = f"min({long_side}/max(iw*sar,ih),{short_side}/min(iw*sar,ih))"
            else:
                factor = f"min({self.resolution_width}/(iw*sar),{self.resolution_height}/ih)"
        elif self.resolution_width is not None:
            factor = f"{self.resolution_width}/(iw*sar)"
        elif self.resolution_height is not None:
            factor = f"{self.resolution_height}/ih"
        if not self.allow_upscaling:
            factor = f"min({factor},1)"

        # Round down to even dimensions (required for h264), biased slightly to absorb float error, and
        # clamped to at least 2px since ffmpeg treats 0 as "keep the source size"
        width_str = f"'max(2,trunc(iw*sar*({factor})/2+0.01)*2)'"
        height_str = f"'max(2,trunc(ih*({factor})/2+0.01)*2)'"

        # Set scale to desired resolution, and set the Sample Aspect Ratio (SAR) to be 1:1,
        # meaning that each pixel of the video presents as a square when viewing in a video player
        return f"scale={width_str}:{height_str},setsar=1/1"


STANDARD_DEFINITION = VideoResolution(resolution_height=480, resolution_width=640, match_orientation=True)
HIGH_DEFINITION = VideoResolution(resolution_height=720, resolution_width=1280, match_orientation=True)
FULL_HD = VideoResolution(resolution_height=1080, resolution_width=1920, match_orientation=True)
QUAD_HD = VideoResolution(resolution_height=1440, resolution_width=2560, match_orientation=True)
ULTRA_HD = VideoResolution(resolution_height=2160, resolution_width=3840, match_orientation=True)

ResolutionSpecifier: TypeAlias = Literal[
    "480p",
    "720p",
    "1080p",
    "1440p",
    "2160p",
]

AnyResolutionType: TypeAlias = ResolutionSpecifier | VideoResolution


def _resolution_from_specifier(specifier: ResolutionSpecifier) -> VideoResolution:
    return {
        "480p": STANDARD_DEFINITION,
        "720p": HIGH_DEFINITION,
        "1080p": FULL_HD,
        "1440p": QUAD_HD,
        "2160p": ULTRA_HD,
    }[specifier]


def scale_factor_from_resolution(resolution: AnyResolutionType) -> str:
    """Build a video filter that scales the video using ffmpeg.

    Args:
        resolution: resolution specifier or explicit / custom resolution to scale video to

    Returns:
        Video filter specifier that can be used with ffmpeg to re-scale video contents
    """
    if isinstance(resolution, VideoResolution):
        return resolution.scale_factor()
    else:
        return _resolution_from_specifier(resolution).scale_factor()
