"""The old import path stays usable during the migration to nominal.video."""

import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest
from nominal import video


def test_legacy_import_warns_at_caller_and_preserves_identity():
    with pytest.warns(FutureWarning, match=r"nominal\.video.*March 7, 2027") as caught:
        import nominal_video

    assert len(caught) == 1
    assert Path(caught[0].filename) == Path(__file__)
    from nominal_video import nominal_video as legacy_extension

    assert legacy_extension.__all__ == video.__all__
    for name in video.__all__:
        assert getattr(nominal_video, name) is getattr(video, name)
        assert getattr(legacy_extension, name) is getattr(video, name)


def test_legacy_import_can_retry_after_warning_as_error():
    script = dedent("""
        import warnings

        try:
            import nominal_video
        except FutureWarning:
            pass
        else:
            raise AssertionError("legacy import did not raise FutureWarning")

        warnings.simplefilter("ignore", FutureWarning)
        import nominal_video.nominal_video
        from nominal.video import Stream

        assert nominal_video.nominal_video.Stream is Stream
    """)
    subprocess.run([sys.executable, "-W", "error::FutureWarning", "-c", script], check=True)
