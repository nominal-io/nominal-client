"""Exercise a sender reconnect in a child process so pytest can time out a GIL deadlock."""

import logging
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, wait

import nominal.video as nv
import pytest


def main(stale, fresh, method, after_refresh):
    bus_failed = threading.Event()
    refreshing = threading.Event()
    background_retry = threading.Event()
    release_bus = threading.Event()
    resume_refresh = threading.Event()

    # identity posts an error, then appsrc posts its downstream flow error.
    # Hold the background loop on the first so the Python sender handles the second.
    def on_bus_error(record):
        if not bus_failed.is_set() and record.getMessage().startswith("[stream] "):
            bus_failed.set()
            release_bus.wait()
        return True

    def on_retry(record):
        if refreshing.is_set() and record.getMessage().startswith("[stream] reconnecting in"):
            background_retry.set()
        return True

    logging.basicConfig()
    retry_logger = logging.getLogger("nominal_video.reconnect")
    retry_logger.addFilter(on_retry)
    retry_logger.setLevel(logging.INFO)
    logger = logging.getLogger("nominal_video.stream")
    logger.addFilter(on_bus_error)
    logger.setLevel(logging.ERROR)

    def refresh():
        refreshing.set()
        resume_refresh.wait()
        return fresh, "new"

    with nv.Stream(nv.Src.test(), nv.Sink.app_encoded()) as encoder:
        frame = encoder.recv_encoded(timeout_ms=2000)
        assert frame is not None
    src = nv.Src.custom(
        "appsrc name=appsrc is-live=true format=time caps=video/x-h264,stream-format=byte-stream,alignment=au "
        "! identity error-after=3 ! h264parse"
    )
    sink = nv.Sink.whip(stale, token="old", refresh_credentials=refresh)
    options = nv.StreamOptions(reconnect=nv.ReconnectOptions(retry_delay_s=0, max_retries=1))
    with nv.Stream(src, [sink, nv.Sink.app_encoded()], options) as stream, ThreadPoolExecutor(2) as workers:
        send = getattr(stream, method)

        def send_until_refresh():
            while not resume_refresh.wait(0.001):
                send(frame.data)

        try:
            for _ in range(3):
                assert send(frame.data)
            assert bus_failed.wait(5), "background loop never saw the pipeline error"
            sender = workers.submit(send_until_refresh)
            assert refreshing.wait(5), "sender did not enter the credential callback"
            if after_refresh != "close":
                if after_refresh == "overlap":
                    release_bus.set()
                    assert background_retry.wait(5), "background loop never entered reconnect"
                resume_refresh.set()
                sender.result()
                release_bus.set()
                assert send(frame.data)
                assert send(frame.data)
                assert stream.recv_encoded(timeout_ms=2000) is not None
                stream.run(seconds=1)
                return

            closing = workers.submit(stream.close)
            # close detaches the public handle before joining the background loop.
            with pytest.raises(RuntimeError, match="stream not open"):
                while True:
                    stream.recv_frame(timeout_ms=0)
            release_bus.set()
            finished, _ = wait([closing], timeout=0.25)
            assert not finished, "close returned during the sender reconnect"
        finally:
            release_bus.set()
            resume_refresh.set()
        sender.result()
        closing.result()


if __name__ == "__main__":
    main(*sys.argv[1:])
