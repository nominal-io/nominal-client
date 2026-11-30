from pathlib import Path

import pytest

from nominal.experimental.spatial._frames import _stage_frame_csvs


def test_interleaved_frames_preserve_rows_and_zero(tmp_path: Path) -> None:
    source = tmp_path / "points.csv"
    source.write_text("x,y,z,time\n1,2,3,0\n4,5,6,1\n7,8,9, 0 \n")
    with _stage_frame_csvs(source, "time") as frames:
        assert [(frame.frame_id, frame.point_count) for frame in frames] == [("0", 2), ("1", 1)]
        assert frames[0].path.read_text().splitlines() == ["x,y,z,time", "1,2,3,0", "7,8,9, 0 "]
        paths = [frame.path for frame in frames]
    assert all(not path.exists() for path in paths)


def test_more_than_open_file_limit_keeps_interleaved_rows(tmp_path: Path) -> None:
    source = tmp_path / "points.csv"
    source.write_text("x,y,z,frame\n" + "".join(f"1,2,3,{index}\n" for index in list(range(70)) * 2))
    with _stage_frame_csvs(source, "frame") as frames:
        assert len(frames) == 70
        assert all(frame.point_count == 2 for frame in frames)
        assert all(len(frame.path.read_text().splitlines()) == 3 for frame in frames)


@pytest.mark.parametrize("contents", ["", "x,y,z\n1,2,3\n", "x,y,z,time\n", "x,y,z,time\n1,2,3,\n"])
def test_invalid_frame_sources_fail_before_ingestion(tmp_path: Path, contents: str) -> None:
    source = tmp_path / "points.csv"
    source.write_text(contents)
    with pytest.raises(ValueError), _stage_frame_csvs(source, "time"):
        pytest.fail("Invalid input must not reach ingestion")


def test_failure_during_ingest_cleans_up_staged_frames(tmp_path: Path) -> None:
    source = tmp_path / "points.csv"
    source.write_text("x,y,z,time\n1,2,3,0\n")
    paths: list[Path] = []
    with pytest.raises(RuntimeError), _stage_frame_csvs(source, "time") as frames:
        paths.extend(frame.path for frame in frames)
        raise RuntimeError("upload failed")
    assert paths and all(not path.exists() for path in paths)
