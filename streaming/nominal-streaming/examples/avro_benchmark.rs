//! Run with `cargo run --release --example avro_benchmark`.
//! Input generation is outside the timer. Each file includes a final sync_all.
use std::time::Instant;

use nominal_api::tonic::io::nominal::scout::api::proto::Channel;
use nominal_api::tonic::io::nominal::scout::api::proto::Points;
use nominal_api::tonic::io::nominal::scout::api::proto::Series;
use nominal_streaming::avro::AvroCodec;
use nominal_streaming::avro::AvroWriter;
use nominal_streaming::consumer::AvroFileConsumer;
use nominal_streaming::consumer::WriteRequestConsumer;
use nominal_streaming::prelude::*;

fn main() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("telemetry.avro");
    for (channels, rows) in [(1, 65536), (64, 1024)] {
        let request = WriteRequestNominal {
            series: (0..channels)
                .map(|ch| {
                    let points = (0..rows)
                        .map(|i| DoublePoint {
                            timestamp: Some(
                                (1_767_268_800_000_000_000i64 + i * 100_000).into_timestamp(),
                            ),
                            value: (0.001 * i as f64 * (1.0 + 0.0037 * ch as f64)).sin(),
                        })
                        .collect();
                    Series {
                        channel: Some(Channel {
                            name: format!("sensor/{ch}"),
                        }),
                        tags: Default::default(),
                        points: Some(Points {
                            points_type: Some(PointsType::DoublePoints(DoublePoints { points })),
                        }),
                    }
                })
                .collect(),
            ..Default::default()
        };
        for codec in [
            None,
            Some(AvroCodec::Snappy),
            Some(AvroCodec::Zstandard(-1)),
            Some(AvroCodec::Zstandard(1)),
            Some(AvroCodec::Zstandard(2)),
            Some(AvroCodec::Zstandard(3)),
        ] {
            let start = Instant::now();
            if let Some(codec) = codec {
                let file = std::fs::File::create(&path).unwrap();
                let mut writer = AvroWriter::with_codec(file, None, codec).unwrap();
                for _ in 0..320 {
                    for series in &request.series {
                        writer.write_series(series).unwrap();
                    }
                    writer.flush().unwrap();
                }
            } else {
                let consumer = AvroFileConsumer::new_lazy(&path, None).unwrap();
                for _ in 0..320 {
                    consumer.consume(&request).unwrap();
                }
                drop(consumer);
            }
            let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.sync_all().unwrap();
            let seconds = start.elapsed().as_secs_f64();
            let size = file.metadata().unwrap().len();
            let label = codec.map_or_else(|| "fallback".to_owned(), |c| format!("{c:?}"));
            println!(
                "{label} {channels}x{rows}: {:.2} Mpoints/s, {size} bytes",
                (channels * rows * 320) as f64 / seconds / 1e6
            );
            drop(file);
            std::fs::remove_file(&path).unwrap();
        }
    }
}
