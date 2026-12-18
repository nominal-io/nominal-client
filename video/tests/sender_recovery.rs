use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use gst::prelude::*;
use gstreamer as gst;
use nominal_video::CreatePipeline;
use nominal_video::DefaultPipeline;
use nominal_video::Sink;
use nominal_video::Src;
use nominal_video::Stream;
use nominal_video::VideoError;
use nominal_video::args::ReconnectOptions;
use nominal_video::args::StreamOptions;

fn stream<P: CreatePipeline>(builder: P) -> Stream<P> {
    Stream::start_multi(
        &Src::App {
            width: 4,
            height: 4,
            format: "GRAY8".into(),
            auto_timestamp: true,
        },
        &[
            Sink::Fake,
            Sink::App {
                format: "GRAY8".into(),
            },
        ],
        StreamOptions {
            reconnect: Some(ReconnectOptions {
                max_retries: Some(1),
                ..ReconnectOptions::new(Duration::ZERO)
            }),
            ..Default::default()
        },
        builder,
    )
    .unwrap()
}

fn post_error(source: &gst::Element) {
    source.post_error_message(gst::error_msg!(gst::LibraryError::Failed, ["test failure"]));
}

fn assert_media(stream: &Stream<impl CreatePipeline>, value: u8) {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        assert!(stream.send_frame([value; 16], None));
        if stream
            .recv_frame(Some(50))
            .is_some_and(|frame| frame.data() == [value; 16])
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "sibling stopped receiving frames"
        );
    }
}

#[test]
fn sender_repairs_only_the_failed_branch() {
    let stream = stream(DefaultPipeline);
    assert_media(&stream, 12);
    let failed = stream.with_element("branch_0", |b| b).unwrap();
    let sibling = stream.with_element("branch_1", |b| b).unwrap();
    post_error(&failed);

    let deadline = Instant::now() + Duration::from_secs(2);
    while !stream
        .with_element("branch_0", |b| b != failed)
        .unwrap_or(false)
    {
        assert!(
            stream.send_frame([0; 16], None),
            "branch error dropped a frame for the sibling"
        );
        assert!(Instant::now() < deadline, "branch did not reconnect");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(stream.with_element("branch_1", |b| b), Some(sibling));
    assert_media(&stream, 42);
}

struct FailOnRebuild(AtomicBool);

impl CreatePipeline for FailOnRebuild {
    fn build(
        &self,
        src: &Src,
        sinks: &[(usize, &Sink)],
        opts: &StreamOptions,
    ) -> Result<gst::Pipeline, VideoError> {
        if self.0.swap(true, Ordering::Relaxed) {
            return Err(VideoError::Pipeline("rebuild failed".into()));
        }
        DefaultPipeline.build(src, sinks, opts)
    }
}

#[test]
fn run_reports_retry_exhaustion_from_sender() {
    let stream = stream(FailOnRebuild(AtomicBool::new(false)));
    let appsrc = stream.with_element("appsrc", |e| e).unwrap();
    post_error(&appsrc);
    // No background bus consumer: the send that returns false owns recovery.
    let deadline = Instant::now() + Duration::from_secs(2);
    while stream.send_frame([0; 16], None) {
        assert!(Instant::now() < deadline, "sender never observed the error");
    }

    let error = stream.run(Some(Duration::from_millis(100))).unwrap_err();
    assert!(error.to_string().contains("max reconnect attempts reached"));
}
