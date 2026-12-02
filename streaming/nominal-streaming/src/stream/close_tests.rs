use std::time::Duration;

use super::*;
use crate::consumer::ConsumerError;
use crate::consumer::ConsumerResult;

const DATASET_RID: &str = "ri.catalog.main.dataset.close-test";

#[derive(Debug)]
struct FailingConsumer;

impl WriteRequestConsumer for FailingConsumer {
    fn consume(&self, _request: &WriteRequestNominal) -> ConsumerResult<()> {
        Err(ConsumerError::RequestError("timed out".into()))
    }
}

#[derive(Debug)]
struct SucceedingConsumer;

impl WriteRequestConsumer for SucceedingConsumer {
    fn consume(&self, _request: &WriteRequestNominal) -> ConsumerResult<()> {
        Ok(())
    }
}

fn avro_point_count(path: &Path) -> usize {
    let reader = apache_avro::Reader::new(std::fs::File::open(path).unwrap()).unwrap();
    reader
        .map(|record| {
            let apache_avro::types::Value::Record(fields) = record.unwrap() else {
                panic!("expected a record");
            };
            fields
                .into_iter()
                .find_map(|(name, value)| match (name.as_str(), value) {
                    ("timestamps", apache_avro::types::Value::Array(values)) => Some(values.len()),
                    _ => None,
                })
                .unwrap()
        })
        .sum()
}

fn opts() -> NominalStreamOpts {
    NominalStreamOpts::default()
        .with_max_points_per_record(10)
        .with_max_request_delay(Duration::from_millis(10))
}

fn enqueue_points(stream: &NominalDatasetStream, count: usize) {
    let points = (0..count)
        .map(|i| DoublePoint {
            timestamp: Some((i as i64).into_timestamp()),
            value: i as f64,
        })
        .collect::<Vec<_>>();
    stream.enqueue(&ChannelDescriptor::new("value"), points);
}

fn stream_with_fallback<P: WriteRequestConsumer + 'static>(
    primary: P,
    path: &Path,
) -> NominalDatasetStream {
    let rid = ResourceIdentifier::new(DATASET_RID).unwrap();
    let fallback = AvroFileConsumer::new_lazy(path, Some(rid.clone())).unwrap();
    NominalDatasetStream::new_with_consumer(
        RequestConsumerWithFallback::new(primary, fallback),
        opts(),
    )
    .with_targets(Some(path.to_path_buf()), Some(rid))
}

#[test]
fn close_reports_the_complete_fallback_file_after_failures() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback.avro");

    let stream = stream_with_fallback(FailingConsumer, &path);
    for _ in 0..5 {
        enqueue_points(&stream, 10);
    }
    let report = stream.close();

    assert_eq!(report.fallback_file.as_deref(), Some(path.as_path()));
    assert_eq!(
        report.dataset_rid,
        Some(ResourceIdentifier::new(DATASET_RID).unwrap())
    );
    assert_eq!(avro_point_count(&path), 50);
}

#[test]
fn close_reports_no_file_when_every_request_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback.avro");

    let stream = stream_with_fallback(SucceedingConsumer, &path);
    enqueue_points(&stream, 10);
    let report = stream.close();

    assert_eq!(report.fallback_file, None);
    assert!(!path.exists());
}

#[test]
fn dropping_without_close_leaves_the_fallback_file_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback.avro");

    let stream = stream_with_fallback(FailingConsumer, &path);
    enqueue_points(&stream, 10);
    drop(stream);

    assert_eq!(avro_point_count(&path), 10);
}

#[test]
fn close_does_not_need_the_runtime_it_is_called_from() {
    // close sends nothing itself, so it completes even inside a current-thread runtime whose only
    // thread it blocks.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback.avro");

    let stream = stream_with_fallback(FailingConsumer, &path);
    enqueue_points(&stream, 10);
    let report = runtime.block_on(async move { stream.close() });

    assert_eq!(report.fallback_file.as_deref(), Some(path.as_path()));
}

#[test]
fn builder_reports_no_fallback_file_when_nothing_failed() {
    let dir = tempfile::tempdir().unwrap();
    let stream = NominalDatasetStreamBuilder::new()
        .stream_to_file(dir.path().join("out.avro"))
        .with_file_fallback(dir.path().join("fallback.avro"))
        .with_options(opts())
        .build();
    enqueue_points(&stream, 10);

    // The file stream never fails, so the fallback file is never created.
    assert_eq!(stream.close(), CloseReport::default());
}
