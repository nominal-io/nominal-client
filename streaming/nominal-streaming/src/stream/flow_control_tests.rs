use super::*;
use crate::consumer::ConsumerError;
use crate::consumer::ConsumerResult;
use crate::listener::NominalStreamListener;

#[derive(Debug)]
struct ControlledConsumer {
    entered: crossbeam_channel::Sender<()>,
    release: crossbeam_channel::Receiver<ConsumerResult<()>>,
    requests: Mutex<Vec<WriteRequestNominal>>,
}

impl WriteRequestConsumer for Arc<ControlledConsumer> {
    fn consume(&self, request: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        self.requests.lock().push(request.clone());
        let _ = self.entered.send(());
        // A token advances one request. Dropping the sender releases all requests, including
        // during assertion unwinding, so a failed test cannot strand its stream behind this gate.
        self.release.recv().unwrap_or(Ok(()))
    }
}

fn controlled_consumer() -> (
    Arc<ControlledConsumer>,
    crossbeam_channel::Sender<ConsumerResult<()>>,
    crossbeam_channel::Receiver<()>,
) {
    let (entered, entered_rx) = crossbeam_channel::unbounded();
    let (release_tx, release) = crossbeam_channel::unbounded();
    (
        Arc::new(ControlledConsumer {
            entered,
            release,
            requests: Mutex::new(Vec::new()),
        }),
        release_tx,
        entered_rx,
    )
}

fn assert_delivered_points(requests: &[WriteRequestNominal], cap: usize, total: usize) {
    let mut values = Vec::new();
    for request in requests {
        let start = values.len();
        for series in &request.series {
            let PointsType::DoublePoints(points) = series
                .points
                .as_ref()
                .unwrap()
                .points_type
                .as_ref()
                .unwrap()
            else {
                panic!("expected double points");
            };
            values.extend(points.points.iter().map(|point| point.value as usize));
        }
        let count = values.len() - start;
        assert!(
            count > 0 && count <= cap,
            "record contains {count} points, limit is {cap}"
        );
    }
    values.sort_unstable();
    assert_eq!(values, (0..total).collect::<Vec<_>>());
}

#[derive(Clone, Copy, Debug)]
enum BatchShape {
    SingleChannel,
    ManyChannels,
    MixedChannels,
}

fn enqueue_batch(
    stream: &NominalDatasetStream,
    shape: BatchShape,
    batch: usize,
    points_per_batch: usize,
) {
    let point = |index| DoublePoint {
        timestamp: None,
        value: (batch * points_per_batch + index) as f64,
    };
    match shape {
        BatchShape::SingleChannel => stream.enqueue(
            &ChannelDescriptor::new(format!("batch-{batch}")),
            (0..points_per_batch).map(point).collect::<Vec<_>>(),
        ),
        BatchShape::ManyChannels => stream.enqueue_many(
            (0..points_per_batch)
                .map(|index| {
                    (
                        ChannelDescriptor::new(format!("batch-{batch}-point-{index}")),
                        vec![point(index)].into_points(),
                    )
                })
                .collect(),
        ),
        BatchShape::MixedChannels => {
            let split = points_per_batch / 2;
            let mut entries = vec![(
                ChannelDescriptor::new(format!("batch-{batch}-grouped")),
                (0..split).map(point).collect::<Vec<_>>().into_points(),
            )];
            entries.extend((split..points_per_batch).map(|index| {
                (
                    ChannelDescriptor::new(format!("batch-{batch}-point-{index}")),
                    vec![point(index)].into_points(),
                )
            }));
            stream.enqueue_many(entries);
        }
    }
}

#[test]
fn drop_wakes_partial_batches_before_flush_deadline() {
    #[derive(Debug)]
    struct CountingConsumer(Arc<AtomicUsize>);
    impl WriteRequestConsumer for CountingConsumer {
        fn consume(&self, request: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
            let count: usize = request
                .series
                .iter()
                .map(|s| points_len(s.points.as_ref().unwrap().points_type.as_ref().unwrap()))
                .sum();
            self.0.fetch_add(count, Ordering::Relaxed);
            Ok(())
        }
    }
    let accepted = Arc::new(AtomicUsize::new(0));
    let stream = NominalDatasetStream::new_with_consumer(
        CountingConsumer(accepted.clone()),
        NominalStreamOpts {
            max_request_delay: Duration::from_secs(60),
            ..Default::default()
        },
    );
    // Let empty processors enter their long idle wait.
    thread::sleep(Duration::from_millis(100));
    stream.enqueue(
        &ChannelDescriptor::new("value"),
        vec![DoublePoint {
            timestamp: None,
            value: 1.0,
        }],
    );
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        drop(stream);
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("drop waited for the flush deadline");
    assert_eq!(accepted.load(Ordering::Relaxed), 1);
    let deadline = Instant::now() + Duration::from_secs(2);
    while Arc::strong_count(&accepted) != 1 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        Arc::strong_count(&accepted),
        1,
        "idle workers retained the consumer"
    );
}

#[test]
fn drop_drains_oversized_detached_and_buffered_batches() {
    const POINTS_PER_BATCH: usize = 4;
    const BATCHES: usize = 3;
    let (consumer, release_tx, entered_rx) = controlled_consumer();
    let stream = NominalDatasetStream::new_with_consumer(
        consumer.clone(),
        NominalStreamOpts::default()
            .with_max_points_per_record(1)
            .with_max_buffered_requests(0)
            .with_request_dispatcher_tasks(1)
            .with_max_request_delay(Duration::from_millis(1)),
    );

    let (admitted_tx, admitted_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let producer = thread::spawn(move || {
        for batch in 0..BATCHES {
            stream.enqueue(
                &ChannelDescriptor::new(format!("batch-{batch}")),
                (0..POINTS_PER_BATCH)
                    .map(|point| DoublePoint {
                        timestamp: None,
                        value: (batch * POINTS_PER_BATCH + point) as f64,
                    })
                    .collect::<Vec<_>>(),
            );
            if batch == 0 {
                entered_rx
                    .recv_timeout(Duration::from_secs(2))
                    .expect("oversized batch did not reach the consumer");
            }
        }
        let _ = admitted_tx.send(());
        drop(stream);
        let _ = done_tx.send(());
    });
    admitted_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("oversized batches were not admitted");
    assert!(
        done_rx.recv_timeout(Duration::from_millis(50)).is_err(),
        "drop completed while the consumer was blocked"
    );

    drop(release_tx);
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("drop did not drain every split request");
    producer.join().unwrap();

    assert_delivered_points(&consumer.requests.lock(), 1, POINTS_PER_BATCH * BATCHES);
}

#[rstest::rstest]
#[case::rendezvous_oversized_narrow(0, 1, 1, 8, 12, BatchShape::SingleChannel)]
#[case::single_slot_exact_capacity(1, 1, 2, 2, 24, BatchShape::SingleChannel)]
#[case::multi_dispatcher_remainder(3, 2, 3, 8, 24, BatchShape::SingleChannel)]
#[case::wide_fitting(1, 2, 4, 4, 24, BatchShape::ManyChannels)]
#[case::wide_underfilled(0, 1, 4, 1, 32, BatchShape::ManyChannels)]
#[case::mixed_oversized(2, 3, 5, 12, 24, BatchShape::MixedChannels)]
fn saturated_dispatchers_apply_backpressure_and_resume_incrementally(
    #[case] queue_capacity: usize,
    #[case] dispatcher_tasks: usize,
    #[case] record_capacity: usize,
    #[case] points_per_batch: usize,
    #[case] batches: usize,
    #[case] shape: BatchShape,
) {
    let total_points = points_per_batch * batches;
    let (consumer, release_tx, entered_rx) = controlled_consumer();
    let stream = NominalDatasetStream::new_with_consumer(
        consumer.clone(),
        NominalStreamOpts::default()
            .with_max_points_per_record(record_capacity)
            .with_max_buffered_requests(queue_capacity)
            .with_request_dispatcher_tasks(dispatcher_tasks)
            .with_max_request_delay(Duration::from_millis(1)),
    );
    let (admitted_tx, admitted_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let producer = thread::spawn(move || {
        for batch in 0..batches {
            enqueue_batch(&stream, shape, batch, points_per_batch);
            admitted_tx.send(()).unwrap();
        }
        drop(stream);
        done_tx.send(()).unwrap();
    });

    // Consume every initial notification so the next one must follow a gate release.
    for _ in 0..dispatcher_tasks {
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("dispatcher did not reach the controlled consumer");
    }
    thread::sleep(Duration::from_millis(50));
    let initially_admitted = admitted_rx.try_iter().count();
    assert!(initially_admitted > 0);
    assert!(
        initially_admitted < batches,
        "all batches bypassed backpressure with queue={queue_capacity}, dispatchers={dispatcher_tasks}, cap={record_capacity}, shape={shape:?}"
    );

    release_tx.send(Ok(())).unwrap();
    entered_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("releasing one request did not resume dispatch");
    thread::sleep(Duration::from_millis(50));
    let admitted_after_release = initially_admitted + admitted_rx.try_iter().count();
    assert!(
        admitted_after_release < batches,
        "one release drained an unbounded amount of producer work"
    );

    drop(release_tx);
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("producer and stream did not finish draining");
    producer.join().unwrap();

    assert_delivered_points(&consumer.requests.lock(), record_capacity, total_points);
}

#[test]
fn oversized_enqueue_does_not_wait_for_consumer() {
    let (consumer, release_tx, _entered_rx) = controlled_consumer();
    let (admitted_tx, admitted_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let producer = thread::spawn(move || {
        let stream = NominalDatasetStream::new_with_consumer(
            consumer,
            NominalStreamOpts::default()
                .with_max_points_per_record(2)
                .with_max_buffered_requests(1)
                .with_request_dispatcher_tasks(1),
        );
        stream.enqueue(
            &ChannelDescriptor::new("large"),
            vec![DoublePoint::default(); 100],
        );
        let _ = admitted_tx.send(());
        drop(stream);
        let _ = done_tx.send(());
    });
    let admitted = admitted_rx.recv_timeout(Duration::from_secs(2)).is_ok();
    drop(release_tx);
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("stream did not drain");
    producer.join().unwrap();
    assert!(
        admitted,
        "oversized input waited for downstream consumption"
    );
}

#[derive(Debug)]
struct Outcomes(std::sync::mpsc::Sender<Result<(), String>>);

impl NominalStreamListener for Outcomes {
    fn on_success(&self, _: &WriteRequestNominal) {
        let _ = self.0.send(Ok(()));
    }

    fn on_error(&self, error: &dyn std::error::Error, _: &WriteRequestNominal) {
        let _ = self.0.send(Err(error.to_string()));
    }
}

#[rstest::rstest]
#[case::shared_file(false)]
#[case::disk_error(true)]
fn saturated_core_spills_and_reports_each_outcome(#[case] block_file: bool) {
    use apache_avro::types::Value;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback.avro");
    let rid = ResourceIdentifier::new("ri.catalog.main.dataset.spill").unwrap();
    let fallback = AvroFileConsumer::new_lazy(&path, Some(rid.clone())).unwrap();
    let (consumer, release, entered) = controlled_consumer();
    let (outcomes, results) = std::sync::mpsc::channel();
    let stream = NominalDatasetStreamBuilder::new()
        .with_options(
            NominalStreamOpts::default()
                .with_max_points_per_record(1)
                .with_max_buffered_requests(1)
                .with_request_dispatcher_tasks(1)
                .with_max_request_delay(Duration::from_millis(1)),
        )
        .with_spill_on_full(true)
        .add_listener(Arc::new(Outcomes(outcomes)))
        .into_stream_with_fallback(consumer.clone(), fallback);
    // Release the dispatcher before dropping the stream if an assertion unwinds.
    let release = release;
    let timeout = Duration::from_secs(5);
    let send = |range: std::ops::Range<i64>| {
        stream.enqueue(
            &ChannelDescriptor::new("value"),
            range
                .map(|i| DoublePoint {
                    timestamp: Some(i.into_timestamp()),
                    value: i as f64,
                })
                .collect::<Vec<_>>(),
        );
    };

    send(0..1);
    entered.recv_timeout(timeout).unwrap();
    assert!(!path.exists());
    if block_file {
        // Occupy the lazy path between stream creation and the first spill.
        std::fs::create_dir(&path).unwrap();
        send(1..3);
        let error = results.recv_timeout(timeout).unwrap().unwrap_err();
        assert!(error.contains("failed to open"), "{error}");
        drop(release);
        drop(stream);
        assert_eq!(consumer.requests.lock().len(), 2);
        return;
    }
    // Request 0 is in flight. Request 1 fills the queue. The rest must finish
    // on disk while Core is still blocked, even across multiple disk batches.
    send(1..6);
    for _ in 2..6 {
        results.recv_timeout(timeout).unwrap().unwrap();
    }
    assert!(path.exists());
    release
        .send(Err(ConsumerError::RequestError("offline".into())))
        .unwrap();
    entered.recv_timeout(timeout).unwrap();
    drop(release);
    send(6..7);
    drop(stream);
    for _ in 0..3 {
        results.recv_timeout(timeout).unwrap().unwrap();
    }
    assert!(results.try_recv().is_err());

    let requests = consumer.requests.lock();
    let attempted: Vec<_> = requests
        .iter()
        .map(|req| {
            let Some(PointsType::DoublePoints(points)) =
                &req.series[0].points.as_ref().unwrap().points_type
            else {
                panic!("expected double points");
            };
            points.points[0].value as i64
        })
        .collect();
    assert_eq!(attempted, [0, 1, 6]);

    let reader = apache_avro::Reader::new(std::fs::File::open(&path).unwrap()).unwrap();
    assert_eq!(
        reader.user_metadata()[crate::avro::DATASET_RID_METADATA_KEY],
        rid.to_string().as_bytes()
    );
    let mut saved = Vec::new();
    for record in reader {
        let Value::Record(fields) = record.unwrap() else {
            panic!("expected Avro record")
        };
        let (_, Value::Array(times)) = fields
            .iter()
            .find(|(name, _)| name == "timestamps")
            .unwrap()
        else {
            panic!("expected timestamps");
        };
        saved.extend_from_slice(times);
    }
    assert_eq!(saved, [2, 3, 4, 5, 0].map(Value::Long));
}

#[test]
fn full_disk_queue_can_resume_on_core_capacity() {
    let (primary, core_rx) = crossbeam_channel::bounded(1);
    let (spill, disk_rx) = crossbeam_channel::bounded(1);
    let queues = RequestQueues {
        primary,
        spill: Some(spill),
    };
    queues.send((WriteRequestNominal::default(), 1)).unwrap();
    queues.send((WriteRequestNominal::default(), 2)).unwrap();
    let sender = thread::spawn(move || queues.send((WriteRequestNominal::default(), 3)));
    assert_eq!(core_rx.recv().unwrap().1, 1);
    assert_eq!(core_rx.recv_timeout(Duration::from_secs(2)).unwrap().1, 3);
    assert_eq!(disk_rx.recv().unwrap().1, 2);
    sender.join().unwrap().unwrap();
}
