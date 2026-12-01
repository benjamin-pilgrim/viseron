"""Tests for fragmenter."""

from __future__ import annotations

import datetime
import os
import shutil
import tempfile
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call, patch

import pytest
from apscheduler.jobstores.base import JobLookupError

from viseron.domains.camera import fragmenter
from viseron.domains.camera.const import MP4BOX_PATH
from viseron.domains.camera.fragmenter import (
    Fragment,
    Fragmenter,
    FragmenterSubProcessWorker,
    generate_playlist,
    get_available_timespans,
    get_skipped_segment_count,
)
from viseron.domains.camera.fragmenter_process import (
    FragmenterWork,
    _extract_extinf_number,
    _extract_program_date_time,
    fragmenter_logger_names,
)
from viseron.helpers import utcnow
from viseron.helpers.child_process_context import get_child_process_context

from tests.common import pickle_for_child_process

PLAYLIST_CONTENT = """#EXTM3U
#EXT-X-VERSION:7
#EXT-X-TARGETDURATION:6
#EXT-X-MEDIA-SEQUENCE:0
#EXT-X-PLAYLIST-TYPE:EVENT
#EXT-X-MAP:URI="init.mp4"
#EXTINF:6.001628,
#EXT-X-PROGRAM-DATE-TIME:2024-08-08T09:59:00.229+0000
1723111140.m4s
#EXTINF:4.010498,
#EXT-X-PROGRAM-DATE-TIME:2024-08-08T09:59:06.231+0000
1723111146.m4s
#EXTINF:5.957438,
#EXT-X-PROGRAM-DATE-TIME:2024-08-08T09:59:10.241+0000
1723111150.m4s
#EXTINF:5.021240,
#EXT-X-PROGRAM-DATE-TIME:2024-08-08T09:59:16.199+0000
1723111156.m4s
#EXTINF:4.983073,
#EXT-X-PROGRAM-DATE-TIME:2024-08-08T09:59:21.220+0000
1723111161.m4s
#EXTINF:4.986003,
#EXT-X-PROGRAM-DATE-TIME:2024-08-08T09:59:26.203+0000
1723111166.m4s
#EXTINF:4.987305,
#EXT-X-PROGRAM-DATE-TIME:2024-08-08T09:59:31.189+0000
1723111171.m4s"""


def test_playlist_marks_encoder_restart_even_with_unchanged_codec():
    """Contiguous timestamps and identical init still need a new HLS decode epoch."""
    now = utcnow()
    fragments = [
        Fragment("1.m4s", "/1.m4s", 5, now, "/init.mp4", run_id="first"),
        Fragment(
            "2.m4s",
            "/2.m4s",
            5,
            now + datetime.timedelta(seconds=5),
            "/init.mp4",
            run_id="second",
        ),
    ]
    playlist = generate_playlist(fragments, "/init.mp4", end=True)
    assert playlist.count("#EXT-X-DISCONTINUITY\n") == 1


def test_generate_playlist() -> None:
    """Test generate_playlist."""
    now = utcnow()
    fragments = [
        Fragment("test1.mp4", "/test/test1.mp4", 5.1, now),
        Fragment("test2.mp4", "/test/test2.mp4", 4.123, now),
    ]
    program_date_time = now.isoformat(timespec="milliseconds")

    playlist = generate_playlist(fragments, "/test/init.mp4", end=True)
    assert (
        playlist
        == f"""#EXTM3U
#EXT-X-VERSION:6
#EXT-X-MEDIA-SEQUENCE:0
#EXT-X-TARGETDURATION:6
#EXT-X-INDEPENDENT-SEGMENTS
#EXT-X-MAP:URI="/test/init.mp4"
#EXT-X-PROGRAM-DATE-TIME:{program_date_time}
#EXTINF:5.1,
/test/test1.mp4
#EXT-X-PROGRAM-DATE-TIME:{program_date_time}
#EXTINF:4.123,
/test/test2.mp4
#EXT-X-ENDLIST"""
    )


PLAYLIST_BASE_TIME = datetime.datetime(2024, 1, 1)


def test_generate_playlist_discontinuity_sequence() -> None:
    """Test generate_playlist uses independent discontinuity sequence."""
    now = utcnow()
    fragments = [
        Fragment("test1.mp4", "/test/test1.mp4", 5, now),
        Fragment(
            "test2.mp4",
            "/test/test2.mp4",
            5,
            now + datetime.timedelta(seconds=20),
        ),
    ]

    playlist = generate_playlist(
        fragments,
        "/test/init.mp4",
        media_sequence=12,
        discontinuity_sequence=3,
    )

    playlist_lines = playlist.splitlines()
    assert "#EXT-X-MEDIA-SEQUENCE:12" in playlist
    assert "#EXT-X-DISCONTINUITY-SEQUENCE:3" in playlist
    assert playlist_lines.count("#EXT-X-DISCONTINUITY") == 1


def _playlist_segment(index: int, program_date_time: str) -> list[str]:
    return [
        f"#EXT-X-PROGRAM-DATE-TIME:2024-01-01T{program_date_time}+00:00",
        "#EXTINF:5.0,",
        f"/test/{index}.m4s",
    ]


@pytest.mark.parametrize(
    ("offsets", "can_skip_until", "max_skipped_segments", "end", "expected"),
    [
        pytest.param(
            [0, 5, 10],
            10,
            0,
            False,
            [
                "#EXTM3U",
                "#EXT-X-VERSION:6",
                "#EXT-X-MEDIA-SEQUENCE:0",
                "#EXT-X-TARGETDURATION:5",
                "#EXT-X-SERVER-CONTROL:CAN-SKIP-UNTIL=10",
                "#EXT-X-INDEPENDENT-SEGMENTS",
                '#EXT-X-MAP:URI="/test/init.mp4"',
                *_playlist_segment(1, "00:00:00.000"),
                *_playlist_segment(2, "00:00:05.000"),
                *_playlist_segment(3, "00:00:10.000"),
            ],
            id="server_control_without_skip",
        ),
        pytest.param(
            [0, 5, 10],
            10,
            3,
            False,
            [
                "#EXTM3U",
                "#EXT-X-VERSION:9",
                "#EXT-X-MEDIA-SEQUENCE:0",
                "#EXT-X-TARGETDURATION:5",
                "#EXT-X-SERVER-CONTROL:CAN-SKIP-UNTIL=10",
                "#EXT-X-INDEPENDENT-SEGMENTS",
                "#EXT-X-SKIP:SKIPPED-SEGMENTS=1",
                '#EXT-X-MAP:URI="/test/init.mp4"',
                *_playlist_segment(2, "00:00:05.000"),
                *_playlist_segment(3, "00:00:10.000"),
            ],
            id="delta_update",
        ),
        pytest.param(
            [0, 20, 25],
            10,
            3,
            False,
            [
                "#EXTM3U",
                "#EXT-X-VERSION:9",
                "#EXT-X-MEDIA-SEQUENCE:0",
                "#EXT-X-TARGETDURATION:5",
                "#EXT-X-SERVER-CONTROL:CAN-SKIP-UNTIL=10",
                "#EXT-X-INDEPENDENT-SEGMENTS",
                "#EXT-X-SKIP:SKIPPED-SEGMENTS=1",
                '#EXT-X-MAP:URI="/test/init.mp4"',
                "#EXT-X-DISCONTINUITY",
                *_playlist_segment(2, "00:00:20.000"),
                *_playlist_segment(3, "00:00:25.000"),
            ],
            id="delta_update_keeps_discontinuity_after_skipped_segment",
        ),
        pytest.param(
            [0, 20, 25, 30],
            10,
            3,
            False,
            [
                "#EXTM3U",
                "#EXT-X-VERSION:9",
                "#EXT-X-MEDIA-SEQUENCE:0",
                "#EXT-X-TARGETDURATION:5",
                "#EXT-X-SERVER-CONTROL:CAN-SKIP-UNTIL=10",
                "#EXT-X-INDEPENDENT-SEGMENTS",
                "#EXT-X-SKIP:SKIPPED-SEGMENTS=2",
                '#EXT-X-MAP:URI="/test/init.mp4"',
                *_playlist_segment(3, "00:00:25.000"),
                *_playlist_segment(4, "00:00:30.000"),
            ],
            # Skipped segments remain part of the playlist, so the discontinuity
            # sequence is not advanced and the client restores the skipped
            # discontinuity from its previous playlist
            id="delta_update_skips_discontinuity_in_skipped_segments",
        ),
        pytest.param(
            [0, 5, 10, 15],
            5,
            1,
            False,
            [
                "#EXTM3U",
                "#EXT-X-VERSION:9",
                "#EXT-X-MEDIA-SEQUENCE:0",
                "#EXT-X-TARGETDURATION:5",
                "#EXT-X-SERVER-CONTROL:CAN-SKIP-UNTIL=5",
                "#EXT-X-INDEPENDENT-SEGMENTS",
                "#EXT-X-SKIP:SKIPPED-SEGMENTS=1",
                '#EXT-X-MAP:URI="/test/init.mp4"',
                *_playlist_segment(2, "00:00:05.000"),
                *_playlist_segment(3, "00:00:10.000"),
                *_playlist_segment(4, "00:00:15.000"),
            ],
            id="delta_update_limited_by_max_skipped_segments",
        ),
        pytest.param(
            [0, 5, 10],
            30,
            3,
            False,
            [
                "#EXTM3U",
                "#EXT-X-VERSION:6",
                "#EXT-X-MEDIA-SEQUENCE:0",
                "#EXT-X-TARGETDURATION:5",
                "#EXT-X-SERVER-CONTROL:CAN-SKIP-UNTIL=30",
                "#EXT-X-INDEPENDENT-SEGMENTS",
                '#EXT-X-MAP:URI="/test/init.mp4"',
                *_playlist_segment(1, "00:00:00.000"),
                *_playlist_segment(2, "00:00:05.000"),
                *_playlist_segment(3, "00:00:10.000"),
            ],
            id="playlist_shorter_than_skip_boundary",
        ),
        pytest.param(
            [0, 5, 10],
            10,
            3,
            True,
            [
                "#EXTM3U",
                "#EXT-X-VERSION:6",
                "#EXT-X-MEDIA-SEQUENCE:0",
                "#EXT-X-TARGETDURATION:5",
                "#EXT-X-INDEPENDENT-SEGMENTS",
                '#EXT-X-MAP:URI="/test/init.mp4"',
                *_playlist_segment(1, "00:00:00.000"),
                *_playlist_segment(2, "00:00:05.000"),
                *_playlist_segment(3, "00:00:10.000"),
                "#EXT-X-ENDLIST",
            ],
            id="ended_playlist_ignores_delta_updates",
        ),
    ],
)
def test_generate_playlist_delta_update(
    offsets: list[int],
    can_skip_until: float,
    max_skipped_segments: int,
    end: bool,
    expected: list[str],
) -> None:
    """Test generate_playlist with Playlist Delta Updates."""
    fragments = [
        Fragment(
            f"{index}.m4s",
            f"/test/{index}.m4s",
            5.0,
            PLAYLIST_BASE_TIME + datetime.timedelta(seconds=offset),
        )
        for index, offset in enumerate(offsets, start=1)
    ]

    playlist = generate_playlist(
        fragments,
        "/test/init.mp4",
        end=end,
        can_skip_until=can_skip_until,
        max_skipped_segments=max_skipped_segments,
    )

    assert playlist == "\n".join(expected)


@pytest.mark.parametrize(
    ("media_sequence", "discontinuity_sequence", "expected"),
    [
        pytest.param(0, 0, ["#EXT-X-MEDIA-SEQUENCE:0"], id="first_playlist"),
        pytest.param(
            3, 0, ["#EXT-X-MEDIA-SEQUENCE:3"], id="no_discontinuities_removed"
        ),
        pytest.param(
            3,
            1,
            ["#EXT-X-MEDIA-SEQUENCE:3", "#EXT-X-DISCONTINUITY-SEQUENCE:1"],
            id="discontinuities_removed",
        ),
    ],
)
def test_generate_playlist_sequence_numbers(
    media_sequence: int, discontinuity_sequence: int, expected: list[str]
) -> None:
    """Test that the media and discontinuity sequences are written independently."""
    fragments = [Fragment("1.m4s", "/test/1.m4s", 5.0, PLAYLIST_BASE_TIME)]

    playlist = generate_playlist(
        fragments,
        "/test/init.mp4",
        media_sequence=media_sequence,
        discontinuity_sequence=discontinuity_sequence,
    )

    assert [line for line in playlist.splitlines() if "-SEQUENCE:" in line] == expected


@pytest.mark.parametrize(
    ("durations", "skip_boundary", "expected"),
    [
        pytest.param([5.0] * 15, 30, 9, id="skips_segments_outside_boundary"),
        pytest.param([5.0] * 6, 30, 0, id="playlist_equal_to_boundary"),
        pytest.param([5.0] * 3, 30, 0, id="playlist_shorter_than_boundary"),
        pytest.param([], 30, 0, id="empty_playlist"),
        pytest.param(
            [10.0, 10.0, 4.0, 6.0, 5.0, 5.0, 5.0, 5.0], 30, 2, id="uneven_durations"
        ),
    ],
)
def test_get_skipped_segment_count(
    durations: list[float], skip_boundary: float, expected: int
) -> None:
    """Test that the fragments at the end of the playlist cover the skip boundary."""
    fragments = [
        Fragment(f"{index}.m4s", f"/test/{index}.m4s", duration, PLAYLIST_BASE_TIME)
        for index, duration in enumerate(durations)
    ]

    assert get_skipped_segment_count(fragments, skip_boundary) == expected


@pytest.mark.parametrize(
    ("segment_starts", "expected"),
    [
        pytest.param([], [], id="no_segments"),
        pytest.param(
            [0, 5, 10],
            [{"start": 0, "end": 15, "duration": 15}],
            id="contiguous",
        ),
        pytest.param(
            [0, 5, 15],
            [{"start": 0, "end": 20, "duration": 20}],
            id="gap_within_one_segment_duration",
        ),
        pytest.param(
            [0, 5, 10, 1000, 1005],
            [
                {"start": 0, "end": 15, "duration": 15},
                {"start": 1000, "end": 1010, "duration": 10},
            ],
            id="gap",
        ),
        pytest.param(
            [0, 5, 1000],
            [
                {"start": 0, "end": 10, "duration": 10},
                {"start": 1000, "end": 1005, "duration": 5},
            ],
            id="single_segment_after_gap",
        ),
    ],
)
def test_get_available_timespans(
    segment_starts: list[int], expected: list[dict[str, int]]
) -> None:
    """Test that segments are merged into timespans that split on gaps."""
    segments = [
        MagicMock(
            orig_ctime=datetime.datetime.fromtimestamp(start, tz=datetime.timezone.utc),
            duration=5,
        )
        for start in segment_starts
    ]
    with patch(
        "viseron.domains.camera.fragmenter.get_time_period_fragments",
        return_value=segments,
    ):
        assert get_available_timespans(MagicMock(), ["test"], 0) == expected


VALID_FRAGMENT = b"\x00\x00\x00\x09moofx\x00\x00\x00\x09mdaty"


def _fragmenter_work(temp_segments_folder: str, segments_folder: str) -> FragmenterWork:
    return FragmenterWork(
        "test_camera",
        temp_segments_folder,
        segments_folder,
        None,
        None,
        get_child_process_context().Event(),
        get_child_process_context().Value("Q", 0),
    )


def test_fragmenter_work_is_picklable() -> None:
    """The work crosses a forkserver boundary, so it must pickle."""
    restored = pickle_for_child_process(
        _fragmenter_work("/tmp/temp_segments", "/tmp/segments")
    )
    assert restored.temp_segments_folder == "/tmp/temp_segments"
    assert restored.segments_folder == "/tmp/segments"


def test_fragmenter_logger_names_match_the_fragmenter_module() -> None:
    """Log levels configured for the fragmenter module must reach the child."""
    for logger_name in fragmenter_logger_names("test_camera"):
        assert logger_name.startswith(f"{fragmenter.__name__}.")


class TestFragmenterWork:
    """Tests for FragmenterWork."""

    def setup_method(self) -> None:
        """Set up test method."""
        self.temp_segments_folder = tempfile.mkdtemp()
        self.segments_folder = tempfile.mkdtemp()
        self.work = _fragmenter_work(self.temp_segments_folder, self.segments_folder)
        self.work.initialize()

    def teardown_method(self) -> None:
        """Tear down test method."""
        self.work._log_pipe.close()
        shutil.rmtree(self.temp_segments_folder)
        shutil.rmtree(self.segments_folder)

    @patch("viseron.domains.camera.fragmenter_process.sp.run")
    def test_mp4box_command(self, mock_sp_run: Mock) -> None:
        """Test mp4box command generation."""
        mock_sp_run.return_value = MagicMock()
        self.work._mp4box_command("test.mp4")
        mock_sp_run.assert_called_once_with(
            [
                MP4BOX_PATH,
                "-logs",
                "dash@error:ncl",
                "-noprog",
                "-dash",
                "10000",
                "-rap",
                "-frag-rap",
                "-segment-name",
                "clip_",
                "-out",
                os.path.join(self.temp_segments_folder, "test", "master.m3u8"),
                os.path.join(self.temp_segments_folder, "test.mp4"),
            ],
            stdout=self.work._log_pipe,
            stderr=self.work._log_pipe,
            check=True,
        )

    @pytest.mark.parametrize("acknowledge", [True, False])
    def test_publish_waits_for_matching_metadata(self, acknowledge: bool) -> None:
        """A fragment is visible only with its init and acknowledged metadata."""
        src = os.path.join(self.temp_segments_folder, "123.m4s")
        init = os.path.join(self.temp_segments_folder, "init.mp4")
        dst = os.path.join(self.segments_folder, "123.m4s")
        with open(src, "wb") as file:
            file.write(VALID_FRAGMENT)
        with open(init, "wb") as file:
            file.write(b"init")

        def process_metadata(item) -> None:
            assert not os.path.exists(dst)
            if "metadata_request" in item and acknowledge:
                self.work._metadata_ack.value = item["metadata_request"]
                self.work._worker_event.set()

        self.work.output_queue = MagicMock()
        self.work.output_queue.put.side_effect = process_metadata
        assert self.work._publish_segment(init, src, dst, utcnow(), 5.0) == acknowledge
        assert os.path.exists(dst) == acknowledge
        assert os.path.exists(src) != acknowledge
        if acknowledge:
            with open(os.path.join(self.segments_folder, "init.mp4"), "rb") as file:
                assert file.read() == b"init"


def test_delayed_ack_does_not_abort_the_next_fragment(tmp_path) -> None:
    """An acknowledgement from an older request cannot reject the current one."""
    init, src, dst = (tmp_path / name for name in ("init.mp4", "old.m4s", "new.m4s"))
    init.write_bytes(b"init")
    src.write_bytes(VALID_FRAGMENT)
    event = threading.Event()
    ack = SimpleNamespace(value=0)
    worker = FragmenterWork(
        "test", str(tmp_path), str(tmp_path), None, None, event, ack
    )
    worker.output_queue = MagicMock()
    request = []

    def receive(item) -> None:
        if "metadata_request" in item:
            request.append(item["metadata_request"])

    worker.output_queue.put.side_effect = receive

    def signal(timeout: float) -> bool:
        assert timeout > 0
        ack.value = next(replies)(request[0])
        return True

    replies = iter((lambda value: value - 1, lambda value: value))
    with patch.object(event, "wait", side_effect=signal):
        assert worker._publish_segment(str(init), str(src), str(dst), utcnow(), 5.0)

    assert dst.read_bytes() == VALID_FRAGMENT
    assert not src.exists()
    assert worker.output_queue.put.call_count == 1


def test_encoder_fragment_retry_survives_playlist_rollover(tmp_path) -> None:
    """A new child can publish the original segment and init after a lost ACK."""
    staging, segments = tmp_path / "staging", tmp_path / "segments"
    staging.mkdir()
    segments.mkdir()
    (staging / "42.m4s").write_bytes(VALID_FRAGMENT)
    (staging / "init.mp4").write_bytes(b"original init")
    (staging / "index.m3u8").write_text("#EXTM3U\n#EXTINF:5,\n42.m4s\n")
    worker = _fragmenter_work(str(staging), str(segments))
    worker.output_queue = MagicMock()
    with patch.object(worker._worker_event, "wait", return_value=False):
        worker.work_input({"cmd": "fragment"})
    assert not (segments / "42.m4s").exists()

    (staging / "index.m3u8").unlink()
    (staging / "init.mp4").write_bytes(b"replacement init")
    worker = _fragmenter_work(str(staging), str(segments))
    worker.output_queue = MagicMock()

    def acknowledge(item) -> None:
        worker._metadata_ack.value = item["metadata_request"]
        worker._worker_event.set()

    worker.output_queue.put.side_effect = acknowledge
    worker.work_input({"cmd": "fragment"})

    assert (segments / "42.m4s").read_bytes() == VALID_FRAGMENT
    assert (segments / "init.mp4").read_bytes() == b"original init"
    metadata = worker.output_queue.put.call_args.args[0]
    assert metadata["duration"] == 5.0
    assert metadata["orig_ctime"] == datetime.datetime.fromtimestamp(
        42, tz=datetime.timezone.utc
    )


class TestFragmenter:
    """Tests for Fragmenter."""

    def setup_method(self) -> None:
        """Set up test method."""
        self.vis = MagicMock()
        self.camera = MagicMock()
        self.camera.identifier = "test_camera"
        self.camera.temp_segments_folder = tempfile.mkdtemp()
        self.camera.segments_folder = tempfile.mkdtemp()
        self.camera.timelapse_folder = None
        self.camera.temp_timelapse_folder = None
        self.camera.stopped = threading.Event()
        self.camera.stopped.set()
        self.fragmenter = Fragmenter(self.vis, self.camera)
        self.fragmenter.start()

    def teardown_method(self) -> None:
        """Tear down test method."""
        self.fragmenter.unload()
        shutil.rmtree(self.camera.temp_segments_folder)
        shutil.rmtree(self.camera.segments_folder)

    def test_drain_waits_for_child_process(self) -> None:
        """Drain returns once the child process has replied."""
        assert self.fragmenter._fragment_worker.drain(timeout=10)


@pytest.mark.parametrize(
    ("cmd", "expected_handled", "expected_result"),
    [
        pytest.param("fragment", 5, None, id="fragment_limits_batch"),
        pytest.param("drain", 7, {"drained": True}, id="drain_handles_all"),
        pytest.param("unknown", 0, None, id="unknown_cmd"),
    ],
)
def test_work_input(
    cmd: str, expected_handled: int, expected_result: dict | None
) -> None:
    """Drain fragments every pending segment and replies when done."""
    work = MagicMock(_last_attempted_fragment="", temp_segments_folder="/nonexistent")
    files = [f"{i}.m4s" for i in range(7)]

    with patch(
        "viseron.domains.camera.fragmenter_process._get_mp4_files_to_fragment",
        return_value=files,
    ):
        result = FragmenterWork.work_input(work, {"cmd": cmd})

    assert result == expected_result
    assert work._handle_m4s.call_count == expected_handled


def test_fragments_missing_from_playlist_are_retained(tmp_path) -> None:
    """Untimed files remain recoverable without starving newer timed footage."""
    staging = tmp_path / "staging"
    segments = tmp_path / "segments"
    staging.mkdir()
    segments.mkdir()
    for number in range(1, 7):
        (staging / f"{number:02}.m4s").write_bytes(VALID_FRAGMENT)
    (staging / "init.mp4").write_bytes(b"init")
    (staging / "index.m3u8").write_text("#EXTM3U\n#EXTINF:5,\n06.m4s\n")
    work = _fragmenter_work(str(staging), str(segments))

    def acknowledge(item) -> None:
        work._metadata_ack.value = item["metadata_request"]
        work._worker_event.set()

    work.output_queue = MagicMock()
    work.output_queue.put.side_effect = acknowledge
    work.work_input({"cmd": "fragment"})
    work.work_input({"cmd": "fragment"})

    assert (segments / "06.m4s").read_bytes() == VALID_FRAGMENT
    # Missing playlist entries remain recoverable rather than being discarded.
    assert len(list(staging.glob("*.m4s"))) == 5


@pytest.mark.parametrize("retained_media", [False, True])
def test_closed_run_metadata_reclaimed_without_removing_active_or_pending_media(
    tmp_path, retained_media
):
    """Repeated camera restarts must not fill RAM with metadata-only run folders."""
    run1 = "20261125T000000.000000Z-123456789abc"
    run2 = "20261125T000001.000000Z-123456789abd"
    spool, storage = tmp_path / "spool", tmp_path / "segments"
    for root in (spool, storage):
        for run in (run1, run2):
            directory = root / run
            directory.mkdir(parents=True)
            (directory / "init.mp4").write_bytes(b"init")
        if retained_media:
            (root / run1 / "1.m4s").write_bytes(b"pending media")
    worker = _fragmenter_work(str(spool), str(storage))
    with patch(
        "viseron.domains.camera.fragmenter_process._get_mp4_files_to_fragment",
        return_value=[],
    ):
        worker.work_input({"cmd": "fragment", "run_id": run1})
        assert (spool / run1).exists()
        worker.work_input({"cmd": "fragment", "run_id": run2})
    for root in (spool, storage):
        assert (root / run2 / "init.mp4").read_bytes() == b"init"
        assert (root / run1).exists() is retained_media
        if retained_media:
            assert (root / run1 / "1.m4s").read_bytes() == b"pending media"


def test_failed_mp4_conversion_preserves_source(tmp_path) -> None:
    """A failed conversion may be transient and must preserve the only input."""
    staging = tmp_path / "staging"
    staging.mkdir()
    source = staging / "42.mp4"
    source.write_bytes(b"invalid mp4")
    worker = _fragmenter_work(str(staging), str(tmp_path / "segments"))
    with patch.object(worker, "_mp4box_command", return_value=False):
        worker.work_input({"cmd": "fragment"})

    assert source.read_bytes() == b"invalid mp4"
    assert not (tmp_path / "segments" / "42.m4s").exists()


def test_worker_does_not_stop_on_shutdown_signal() -> None:
    """Only the Fragmenter stops the worker, so it is never stopped concurrently."""
    vis = MagicMock()

    with (
        patch("viseron.helpers.child_process_worker.RestartableThread"),
        patch("viseron.helpers.child_process_worker.RestartableProcess"),
    ):
        FragmenterSubProcessWorker(
            vis, MagicMock(), MagicMock(), "/tmp/temp", "/tmp/segments", MagicMock()
        )

    vis.register_signal_handler.assert_not_called()


def test_worker_child_state() -> None:
    """The forkserver child receives the work pickled, without parent state."""
    camera = MagicMock()
    camera.identifier = "test_camera"
    camera.timelapse_folder = "/timelapse/test_camera"
    camera.temp_timelapse_folder = "/tmp/timelapse/test_camera"
    with (
        patch("viseron.helpers.child_process_worker.RestartableThread"),
        patch("viseron.helpers.child_process_worker.RestartableProcess"),
    ):
        worker = FragmenterSubProcessWorker(
            MagicMock(), MagicMock(), camera, "/tmp/temp", "/segments", MagicMock()
        )

    assert worker._mp_context.get_start_method() == "forkserver"
    work = pickle_for_child_process(worker._work)
    assert work.segments_folder == "/segments"
    assert work._timelapse_folder == "/timelapse/test_camera"


class TestFragmenterLifecycle:
    """Tests for starting and stopping the Fragmenter child process."""

    def setup_method(self) -> None:
        """Set up test method."""
        self.vis = MagicMock()
        self.camera = MagicMock()
        self.camera.identifier = "test_camera"
        self.camera.temp_segments_folder = tempfile.mkdtemp()
        self.camera.temp_timelapse_folder = None
        self.camera.stopped = threading.Event()
        self._worker_patcher = patch(
            "viseron.domains.camera.fragmenter.FragmenterSubProcessWorker"
        )
        self.mock_worker_cls = self._worker_patcher.start()
        self.mock_worker = self.mock_worker_cls.return_value
        self.mock_job = self.vis.background_scheduler.add_job.return_value
        self.fragmenter = Fragmenter(self.vis, self.camera)

    def teardown_method(self) -> None:
        """Tear down test method."""
        self._worker_patcher.stop()
        shutil.rmtree(self.camera.temp_segments_folder)

    def test_init_does_not_start_worker(self) -> None:
        """No child process is spawned until the camera is started."""
        self.mock_worker_cls.assert_not_called()
        self.vis.background_scheduler.add_job.assert_not_called()

    def test_start_is_idempotent(self) -> None:
        """Starting twice spawns a single worker and job."""
        self.fragmenter.start()
        self.fragmenter.start()

        self.mock_worker_cls.assert_called_once()
        self.vis.background_scheduler.add_job.assert_called_once()

    def test_stop_is_idempotent(self) -> None:
        """Stopping twice stops the worker and removes the job only once."""
        self.fragmenter.start()
        self.fragmenter.stop()
        self.fragmenter.stop()

        self.mock_worker.stop.assert_called_once_with()
        self.mock_job.remove.assert_called_once_with()

    @pytest.mark.parametrize(
        "drained",
        [
            pytest.param(True, id="drained"),
            pytest.param(False, id="drain_timed_out"),
        ],
    )
    def test_stop_drains_before_stopping_worker(self, drained: bool) -> None:
        """Pending segments are fragmented before the worker is stopped."""
        manager = MagicMock()
        manager.attach_mock(self.mock_job.remove, "remove_job")
        manager.attach_mock(self.mock_worker.drain, "drain")
        manager.attach_mock(self.mock_worker.stop, "stop")
        self.mock_worker.drain.return_value = drained
        self.fragmenter.start()

        self.fragmenter.stop()

        assert [name for name, _, _ in manager.mock_calls] == [
            "remove_job",
            "drain",
            "stop",
        ]

    def test_stop_after_scheduler_removed_job(self) -> None:
        """Viseron removes all jobs before shutdown, which must not skip the stop."""
        self.mock_job.remove.side_effect = JobLookupError("fragment_test_camera")
        self.fragmenter.start()

        self.fragmenter.stop()

        self.mock_worker.stop.assert_called_once_with()

    def test_shutdown_stops_worker(self) -> None:
        """The shutdown signal stops a worker whose camera was not stopped by NVR."""
        self.camera.stopped.set()
        self.fragmenter.start()

        self.fragmenter._shutdown()

        self.mock_worker.drain.assert_called_once()
        self.mock_worker.stop.assert_called_once_with()

    def test_shutdown_during_camera_stop_stops_worker_once(self) -> None:
        """The shutdown signal waits for a stop_camera() drain instead of racing it."""
        drain_started = threading.Event()
        release_drain = threading.Event()

        def blocking_drain(**_kwargs: float) -> bool:
            drain_started.set()
            return release_drain.wait(5)

        self.mock_worker.drain.side_effect = blocking_drain
        self.fragmenter.start()
        self.camera.stopped.set()
        camera_stop = threading.Thread(target=self.fragmenter.stop)
        shutdown = threading.Thread(target=self.fragmenter._shutdown)

        camera_stop.start()
        assert drain_started.wait(5)
        shutdown.start()
        shutdown.join(0.2)
        # Blocked on the lock held by the draining camera stop
        assert shutdown.is_alive()
        release_drain.set()
        camera_stop.join(5)
        shutdown.join(5)

        self.mock_worker.drain.assert_called_once()
        self.mock_worker.stop.assert_called_once_with()

    def test_stop_without_start(self) -> None:
        """Stopping a fragmenter that was never started does nothing."""
        self.fragmenter.stop()

        self.mock_worker.stop.assert_not_called()

    def test_restart_spawns_new_worker(self) -> None:
        """A stopped worker cannot be reused, so a new one is spawned on start."""
        self.fragmenter.start()
        self.fragmenter.stop()
        self.fragmenter.start()

        assert self.mock_worker_cls.call_count == 2
        assert self.vis.background_scheduler.add_job.call_count == 2

    def test_unload_stops_worker(self) -> None:
        """Unloading a started fragmenter stops the worker."""
        self.fragmenter.start()
        self.fragmenter.unload()

        self.mock_worker.stop.assert_called_once_with()
        self.mock_job.remove.assert_called_once_with()

    def test_fragment_command_after_stop(self) -> None:
        """A job run racing with stop does not send work to the stopped worker."""
        self.fragmenter.start()
        self.fragmenter.stop()

        self.fragmenter._fragment_command()

        self.mock_worker.input_queue.put.assert_not_called()

    def test_fragment_command_while_started(self) -> None:
        """A running fragmenter sends fragment commands to its worker."""
        self.fragmenter.start()

        self.fragmenter._fragment_command()

        self.mock_worker.input_queue.put.assert_called_once_with(
            {"cmd": "fragment"}, timeout=1
        )


def test_extract_extinf_number():
    """Test _extract_extinf_number."""
    extinf_number = _extract_extinf_number(PLAYLIST_CONTENT, "1723111150.m4s")
    assert extinf_number == 5.957438


def test_extract_program_date_time() -> None:
    """Test _extract_program_date_time."""
    date_time_tag = _extract_program_date_time(PLAYLIST_CONTENT, "1723111156.m4s")
    assert date_time_tag == datetime.datetime(
        2024, 8, 8, 9, 59, 16, 199000, tzinfo=datetime.timezone.utc
    )


@pytest.mark.parametrize(
    ("handler", "file", "m3u8", "expected_orig_ctime", "expected_frame"),
    [
        pytest.param(
            "_handle_m4s",
            "1723111156.m4s",
            PLAYLIST_CONTENT,
            datetime.datetime(
                2024, 8, 8, 9, 59, 16, 199000, tzinfo=datetime.timezone.utc
            ),
            "1723111156.jpg",
            id="encoder_program_date_time",
        ),
        pytest.param(
            "_handle_m4s",
            "1723111156_0000000003.m4s",
            "#EXTINF:5.0,\n1723111156_0000000003.m4s\n",
            datetime.datetime(2024, 8, 8, 9, 59, 16, tzinfo=datetime.timezone.utc),
            "1723111156_0000000003.jpg",
            id="sequenced_filename_epoch",
        ),
        pytest.param(
            "_handle_mp4",
            "1723111156.mp4",
            "#EXTINF:5.0,\nclip_1.m4s\n",
            datetime.datetime(2024, 8, 8, 9, 59, 16, tzinfo=datetime.timezone.utc),
            "1723111156.jpg",
            id="mp4box_filename_epoch",
        ),
    ],
)
def test_timelapse_frame_metadata_uses_segment_orig_ctime(
    handler: str,
    file: str,
    m3u8: str,
    expected_orig_ctime: datetime.datetime,
    expected_frame: str,
    tmp_path,
) -> None:
    """The frame is inserted with its segment's timestamp, not the DB insert time."""
    (tmp_path / file).write_bytes(VALID_FRAGMENT)
    (tmp_path / "init.mp4").write_bytes(b"init")
    work = FragmenterWork(
        "test_camera",
        str(tmp_path),
        "/segments",
        "/timelapse/test_camera",
        "/tmp/timelapse/test_camera",
        MagicMock(),
        MagicMock(),
    )
    order = MagicMock()
    work.output_queue = order.output_queue

    def acknowledge(item) -> None:
        work._metadata_ack.value = item["metadata_request"]

    work.output_queue.put.side_effect = acknowledge

    with (
        patch.object(work, "_read_m3u8", return_value=m3u8),
        patch.object(work, "_read_m3u8_mp4box", return_value=m3u8),
        patch.object(work, "_mp4box_command", return_value=True),
        patch.object(work, "_publish_segment") as publish,
        patch("viseron.domains.camera.fragmenter_process.sp.run") as mock_run,
        patch(
            "viseron.domains.camera.fragmenter_process.shutil.move", order.shutil.move
        ),
        patch("viseron.domains.camera.fragmenter_process.os.remove"),
    ):
        mock_run.return_value.returncode = 0
        getattr(work, handler)(file)

    frame_path = f"/timelapse/test_camera/{expected_frame}"
    frame_metadata = order.output_queue.put.call_args.args[0]
    assert frame_metadata["path"] == frame_path
    assert frame_metadata["orig_ctime"] == expected_orig_ctime
    frame_meta = call.output_queue.put(frame_metadata)
    # The metadata must be registered before the file appears in the tier
    frame_move = call.shutil.move(
        f"/tmp/timelapse/test_camera/{expected_frame}", frame_path
    )
    assert order.mock_calls.index(frame_meta) < order.mock_calls.index(frame_move)
    assert publish.call_args.args[-2] == expected_orig_ctime


def test_run_publication_keeps_one_immutable_init(tmp_path):
    """Publish one init per run and retain footage if its init changes."""
    run = "20261201T000000.000000Z-123456789abc"
    spool, storage = tmp_path / "spool", tmp_path / "segments"
    staging = spool / run
    staging.mkdir(parents=True)
    storage.mkdir()
    init = staging / "init.mp4"
    init.write_bytes(b"first init")
    worker = _fragmenter_work(str(spool), str(storage))

    def acknowledge(item):
        if "metadata_request" in item:
            worker._metadata_ack.value = item["metadata_request"]
            worker._worker_event.set()

    worker.output_queue = MagicMock()
    worker.output_queue.put.side_effect = acknowledge
    for number in (1, 2):
        (staging / f"{number}.m4s").write_bytes(VALID_FRAGMENT)
        (staging / "index.m3u8").write_text(f"#EXTM3U\n#EXTINF:5,\n{number}.m4s\n")
        worker.work_input({"cmd": "fragment", "run_id": run})
    destination = storage / run
    assert sorted(p.name for p in destination.iterdir()) == [
        "1.m4s",
        "2.m4s",
        "init.mp4",
    ]
    assert (destination / "1.m4s").read_bytes() == VALID_FRAGMENT
    init.write_bytes(b"changed init")
    (staging / "3.m4s").write_bytes(VALID_FRAGMENT)
    (staging / "index.m3u8").write_text("#EXTM3U\n#EXTINF:5,\n3.m4s\n")
    worker.work_input({"cmd": "fragment", "run_id": run})
    assert (destination / "init.mp4").read_bytes() == b"first init"
    assert not (destination / "3.m4s").exists()
    assert any(
        p.is_file() and p.read_bytes() == VALID_FRAGMENT for p in spool.rglob("*")
    )
