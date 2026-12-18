use super::*;

#[test]
#[should_panic(expected = "mismatched types")]
fn test_mismatched_array_types_panics() {
    // Protects the exhaustive match in SeriesBufferGuard::extend from being
    // silently simplified to a catch-all: pushing a DoubleArray and then a
    // StringArray to the same channel must panic at buffer merge time.
    //
    // Exercise the buffer directly under one lock. Between public enqueue
    // calls, a worker could flush the first array and prevent the mismatch.
    // This also avoids the stream's shutdown hang during panic without using
    // ManuallyDrop, which would leave its workers running.
    let buffer = SeriesBuffer::new(100);
    let mut guard = buffer.lock();
    let descriptor = ChannelDescriptor::new("mixed_array");
    guard.extend(
        &descriptor,
        vec![DoubleArrayPoint {
            timestamp: None,
            value: vec![1.0, 2.0],
        }],
    );
    guard.extend(
        &descriptor,
        vec![StringArrayPoint {
            timestamp: None,
            value: vec!["a".into()],
        }],
    );
}

#[test]
fn empty_batches_do_not_block_waiting_producers() {
    // A zero-point batch must not leave an entry in the buffer: the processor only flushes, and so
    // only notifies waiting producers, when the count is non-zero, so a producer waiting on a
    // buffer holding only empty entries would never be woken.
    let buffer = Arc::new(SeriesBuffer::new(100));
    buffer
        .lock()
        .extend(&ChannelDescriptor::new("empty"), Vec::<DoublePoint>::new());
    assert!(buffer.points.lock().is_empty());
    assert!(buffer.is_empty());

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn({
        let buffer = Arc::clone(&buffer);
        move || {
            buffer.on_notify(|mut guard| {
                guard.extend(
                    &ChannelDescriptor::new("value"),
                    vec![DoublePoint {
                        timestamp: None,
                        value: 1.0,
                    }],
                )
            });
            let _ = done_tx.send(());
        }
    });
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("on_notify waited on a buffer holding no points");
    assert_eq!(buffer.count(), 1);
}

fn core_builder(runtime: &tokio::runtime::Runtime) -> NominalDatasetStreamBuilder {
    NominalDatasetStreamBuilder::new().stream_to_core(
        BearerToken::new("unused").unwrap(),
        ResourceIdentifier::new("ri.catalog.main.dataset.00000000-0000-0000-0000-000000000000")
            .unwrap(),
        runtime.handle().clone(),
    )
}

#[test]
fn file_fallback_is_not_created_without_a_failed_request() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();

    let stream = core_builder(&runtime)
        .with_file_fallback(directory.path().join("fallback.avro"))
        .try_build()
        .unwrap();
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);

    drop(stream);
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[test]
fn existing_file_fallback_is_left_untouched() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fallback.avro");
    std::fs::write(&path, b"undelivered points").unwrap();

    let stream = core_builder(&runtime)
        .with_file_fallback(&path)
        .try_build()
        .unwrap();
    drop(stream);

    assert_eq!(std::fs::read(&path).unwrap(), b"undelivered points");
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
}

#[test]
fn file_fallback_name_includes_the_start_time() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fallback.avro");

    let consumer = core_builder(&runtime)
        .with_file_fallback(&path)
        .fallback_consumer()
        .unwrap()
        .unwrap();

    let used = consumer.path();
    let name = used.file_name().unwrap().to_str().unwrap();
    assert_eq!(used.parent(), path.parent());
    assert!(
        name.starts_with("fallback_") && name.ends_with(".avro"),
        "{name}"
    );
    assert_ne!(used, path);
}

#[test]
fn unusable_file_fallback_leaves_stream_to_file_untouched() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("data.avro");
    let parent = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(&file, b"previous data").unwrap();

    let result = NominalDatasetStreamBuilder::new()
        .stream_to_file(&file)
        .with_file_fallback(parent.path().join("fallback.avro"))
        .try_build();

    assert!(matches!(result, Err(StreamBuildError::File { .. })));
    assert_eq!(std::fs::read(&file).unwrap(), b"previous data");
}

#[test]
fn try_build_returns_error_when_file_fallback_cannot_be_opened() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let parent = tempfile::NamedTempFile::new().unwrap();

    let result = core_builder(&runtime)
        .with_file_fallback(parent.path().join("fallback.avro"))
        .try_build();

    assert!(matches!(result, Err(StreamBuildError::File { .. })));
}

#[test]
fn try_build_returns_error_when_stream_to_file_cannot_be_opened() {
    let parent = tempfile::NamedTempFile::new().unwrap();

    let result = NominalDatasetStreamBuilder::new()
        .stream_to_file(parent.path().join("data.avro"))
        .try_build();

    assert!(matches!(result, Err(StreamBuildError::File { .. })));
}

#[test]
fn try_build_returns_error_for_invalid_targets() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("data.avro");

    let no_target = NominalDatasetStreamBuilder::new().try_build();
    assert!(matches!(no_target, Err(StreamBuildError::Invalid(_))));

    let all_targets = core_builder(&runtime)
        .stream_to_file(&file)
        .with_file_fallback(directory.path().join("fallback.avro"))
        .try_build();
    assert!(matches!(all_targets, Err(StreamBuildError::Invalid(_))));
    assert!(!file.exists());
}

#[test]
#[should_panic(expected = "failed to open")]
fn build_panics_when_file_fallback_cannot_be_opened() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let parent = tempfile::NamedTempFile::new().unwrap();

    core_builder(&runtime)
        .with_file_fallback(parent.path().join("fallback.avro"))
        .build();
}

#[test]
fn try_build_returns_error_for_invalid_base_api_url() {
    let runtime = tokio::runtime::Runtime::new().unwrap();

    let result = core_builder(&runtime)
        .with_options(NominalStreamOpts::default().with_base_api_url("not a url"))
        .try_build();

    let Err(StreamBuildError::InvalidUrl { url, .. }) = result else {
        panic!("expected an invalid url error");
    };
    assert_eq!(url, "not a url");
}

#[rstest::rstest]
#[case::zero_record_limit(NominalStreamOpts::default().with_max_points_per_record(0))]
#[case::zero_dispatchers(NominalStreamOpts::default().with_request_dispatcher_tasks(0))]
fn try_build_rejects_zero_options_before_creating_files(#[case] opts: NominalStreamOpts) {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("data.avro");

    let result = NominalDatasetStreamBuilder::new()
        .stream_to_file(&file)
        .with_options(opts)
        .try_build();

    assert!(matches!(result, Err(StreamBuildError::Invalid(_))));
    assert!(!file.exists());
}

#[test]
#[should_panic(expected = "request_dispatcher_tasks must be greater than zero")]
fn new_with_consumer_rejects_zero_dispatchers() {
    NominalDatasetStream::new_with_consumer(
        DiscardingConsumer,
        NominalStreamOpts::default().with_request_dispatcher_tasks(0),
    );
}

#[derive(Debug)]
struct DiscardingConsumer;

impl WriteRequestConsumer for DiscardingConsumer {
    fn consume(&self, _request: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        Ok(())
    }
}

#[derive(Debug)]
struct FailedConsumer;
impl WriteRequestConsumer for FailedConsumer {
    fn consume(&self, _: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        Err(crate::consumer::ConsumerError::RequestError(
            "upload failed".into(),
        ))
    }
}

#[test]
fn close_reports_delivery_failure_and_retains_it() {
    let mut stream =
        NominalDatasetStream::new_with_consumer(FailedConsumer, NominalStreamOpts::default());
    {
        let mut writer = stream.double_writer(ChannelDescriptor::new("buffered"));
        writer.push(Duration::from_secs(1), 42.0);
    }
    let first = stream.close().unwrap_err().to_string();
    assert!(first.contains("upload failed"));
    assert_eq!(first, stream.close().unwrap_err().to_string());
}

#[derive(Debug)]
struct FinishFailure;
impl WriteRequestConsumer for FinishFailure {
    fn consume(&self, _: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        Ok(())
    }
    fn finish(&self) -> crate::consumer::ConsumerResult<()> {
        Err(crate::consumer::ConsumerError::RequestError(
            "finish failed".into(),
        ))
    }
}

#[test]
fn close_reports_finish_failure_through_wrappers() {
    let consumer = ListeningWriteRequestConsumer::new(
        DualWriteRequestConsumer::new(FinishFailure, FinishFailure),
        vec![],
    );
    let mut stream =
        NominalDatasetStream::new_with_consumer(consumer, NominalStreamOpts::default());
    assert!(stream
        .close()
        .unwrap_err()
        .to_string()
        .contains("finish failed"));
}

#[derive(Debug)]
struct PanicOnceConsumer(Arc<AtomicUsize>);
impl WriteRequestConsumer for PanicOnceConsumer {
    fn consume(&self, _: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            panic!("consumer panic");
        }
        Ok(())
    }
}

#[test]
fn start_time_is_appended_to_names_without_an_extension() {
    let path = std::path::Path::new("dir/fallback");
    let stamped = with_start_time(path);
    assert_eq!(stamped.parent(), path.parent());
    let name = stamped.file_name().unwrap().to_str().unwrap();
    assert!(name.starts_with("fallback_"), "{name}");
    assert!(stamped.extension().is_none());
}

#[test]
fn close_reports_panic_and_keeps_draining() {
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let count = Arc::new(AtomicUsize::new(0));
        let mut stream = NominalDatasetStream::new_with_consumer(
            PanicOnceConsumer(count.clone()),
            NominalStreamOpts::default()
                .with_max_points_per_record(1)
                .with_request_dispatcher_tasks(1),
        );
        stream.enqueue(
            &ChannelDescriptor::new("points"),
            vec![
                DoublePoint {
                    timestamp: None,
                    value: 1.0
                };
                3
            ],
        );
        let error = stream.close().unwrap_err().to_string();
        tx.send((error, count.load(Ordering::SeqCst))).unwrap();
    });
    let (error, count) = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("close hung after panic");
    assert!(error.contains("consumer panic"));
    assert_eq!(count, 3);
}

#[test]
fn close_drains_typed_writer_to_fallback_and_finishes_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback.avro");
    let file = AvroFileConsumer::new_with_full_path(&path, false, None).unwrap();
    let mut stream = NominalDatasetStream::new_with_consumer(
        RequestConsumerWithFallback::new(FailedConsumer, file),
        NominalStreamOpts::default(),
    );
    {
        let mut writer = stream.double_writer(ChannelDescriptor::new("buffered"));
        writer.push(Duration::from_secs(1), 42.0);
    }
    stream.close().unwrap();
    stream.close().unwrap();
    let records = apache_avro::Reader::new(std::fs::File::open(path).unwrap())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(records.len(), 1);
    let apache_avro::types::Value::Record(fields) = &records[0] else {
        panic!("expected record")
    };
    assert!(fields.iter().any(|(key, value)| key == "values"
        && *value
            == apache_avro::types::Value::Array(vec![apache_avro::types::Value::Union(
                0,
                Box::new(apache_avro::types::Value::Double(42.0))
            )])));
}

#[test]
fn close_reports_primary_and_fallback_failure() {
    let mut stream = NominalDatasetStream::new_with_consumer(
        RequestConsumerWithFallback::new(FailedConsumer, FailedConsumer),
        NominalStreamOpts::default(),
    );
    stream.enqueue(
        &ChannelDescriptor::new("point"),
        vec![DoublePoint {
            timestamp: None,
            value: 1.0,
        }],
    );
    assert!(stream
        .close()
        .unwrap_err()
        .to_string()
        .contains("upload failed"));
}

#[test]
fn close_observes_unexpected_worker_panic() {
    let mut stream =
        NominalDatasetStream::new_with_consumer(FailedConsumer, NominalStreamOpts::default());
    stream
        .workers
        .push(thread::spawn(|| panic!("batch worker failed")));
    assert!(stream
        .close()
        .unwrap_err()
        .to_string()
        .contains("batch worker failed"));
}

#[test]
#[should_panic(expected = "stream is closed")]
fn enqueue_after_close_is_rejected() {
    let mut stream =
        NominalDatasetStream::new_with_consumer(FailedConsumer, NominalStreamOpts::default());
    stream.close().unwrap();
    stream.enqueue(
        &ChannelDescriptor::new("late"),
        vec![DoublePoint {
            timestamp: None,
            value: 1.0,
        }],
    );
}

#[derive(Debug)]
struct MissingTokenConsumer;
impl WriteRequestConsumer for MissingTokenConsumer {
    fn consume(&self, _: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        Err(crate::consumer::ConsumerError::MissingTokenError)
    }
}

#[test]
fn missing_token_with_successful_fallback_is_preserved() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback.avro");
    let file = AvroFileConsumer::new_with_full_path(&path, false, None).unwrap();
    let mut stream = NominalDatasetStream::new_with_consumer(
        RequestConsumerWithFallback::new(MissingTokenConsumer, file),
        NominalStreamOpts::default(),
    );
    stream.enqueue(
        &ChannelDescriptor::new("point"),
        vec![DoublePoint {
            timestamp: Some(crate::prelude::Timestamp {
                seconds: 0,
                nanos: 0,
            }),
            value: 1.0,
        }],
    );
    stream.close().unwrap();
    assert_eq!(
        apache_avro::Reader::new(std::fs::File::open(path).unwrap())
            .unwrap()
            .count(),
        1
    );
}

#[derive(Debug)]
struct PanicFinish;
impl WriteRequestConsumer for PanicFinish {
    fn consume(&self, _: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        Ok(())
    }
    fn finish(&self) -> crate::consumer::ConsumerResult<()> {
        panic!("finish panicked")
    }
}
#[derive(Debug)]
struct CountFinish(Arc<AtomicUsize>);
impl WriteRequestConsumer for CountFinish {
    fn consume(&self, _: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        Ok(())
    }
    fn finish(&self) -> crate::consumer::ConsumerResult<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn finish_panic_still_finalizes_other_destination() {
    let count = Arc::new(AtomicUsize::new(0));
    let mut stream = NominalDatasetStream::new_with_consumer(
        DualWriteRequestConsumer::new(PanicFinish, CountFinish(count.clone())),
        NominalStreamOpts::default(),
    );
    assert!(stream
        .close()
        .unwrap_err()
        .to_string()
        .contains("finish panicked"));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let mut fallback_stream = NominalDatasetStream::new_with_consumer(
        RequestConsumerWithFallback::new(PanicFinish, CountFinish(count.clone())),
        NominalStreamOpts::default(),
    );
    assert!(fallback_stream.close().is_err());
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[test]
fn primary_panic_is_preserved_by_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback.avro");
    let file = AvroFileConsumer::new_with_full_path(&path, false, None).unwrap();
    let mut stream = NominalDatasetStream::new_with_consumer(
        RequestConsumerWithFallback::new(PanicOnceConsumer(Arc::new(AtomicUsize::new(0))), file),
        NominalStreamOpts::default(),
    );
    stream.enqueue(
        &ChannelDescriptor::new("point"),
        vec![DoublePoint {
            timestamp: Some(crate::prelude::Timestamp {
                seconds: 0,
                nanos: 0,
            }),
            value: 1.0,
        }],
    );
    stream.close().unwrap();
    assert_eq!(
        apache_avro::Reader::new(std::fs::File::open(path).unwrap())
            .unwrap()
            .count(),
        1
    );
}
