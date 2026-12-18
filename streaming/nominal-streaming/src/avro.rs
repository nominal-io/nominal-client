//! Write Nominal AvroStream object containers from columns or streaming requests.

use std::collections::HashMap;
use std::io;
use std::io::Write;
use std::sync::LazyLock;

use apache_avro::Codec;
use conjure_object::ResourceIdentifier;
use nominal_api::tonic::io::nominal::scout::api::proto::Series;

use crate::prelude::ArrayType;
use crate::prelude::PointsType;
use crate::prelude::Timestamp;

pub const DATASET_RID_METADATA_KEY: &str = "nominal.dataset_rid";

pub static CORE_SCHEMA_STR: &str = r#"{
  "type": "record",
  "name": "AvroStream",
  "namespace": "io.nominal.ingest",
  "fields": [
      {
          "name": "channel",
          "type": "string",
          "doc": "Channel/series name (e.g., 'vehicle_id', 'col_1', 'temperature')"
      },
      {
          "name": "timestamps",
          "type": {"type": "array", "items": "long"},
          "doc": "Array of Unix timestamps in nanoseconds"
      },
      {
          "name": "values",
          "type": {"type": "array", "items": [
              "double",
              "string",
              "long",
              {"type": "record", "name": "DoubleArray", "fields": [{"name": "items", "type": {"type": "array", "items": "double"}}]},
              {"type": "record", "name": "StringArray", "fields": [{"name": "items", "type": {"type": "array", "items": "string"}}]},
              {"type": "record", "name": "JsonStruct", "fields": [{"name": "json", "type": "string"}]}
          ]},
          "doc": "Array of values. Can be doubles, longs, strings, arrays, or JSON structs"
      },
      {
          "name": "tags",
          "type": {"type": "map", "values": "string"},
          "default": {},
          "doc": "Key-value metadata tags"
      }
  ]
}
"#;

pub static CORE_AVRO_SCHEMA: LazyLock<apache_avro::Schema> = LazyLock::new(|| {
    let json = serde_json::from_str(CORE_SCHEMA_STR).expect("Failed to parse JSON schema");
    apache_avro::Schema::parse(&json).expect("Failed to parse Avro schema")
});

/// Compression for Avro data blocks.
#[derive(Debug, Clone, Copy)]
pub enum AvroCodec {
    /// Zstandard compression level. Higher levels favor smaller files.
    Zstandard(i32),
    /// For readers that only support Snappy.
    Snappy,
}

impl Default for AvroCodec {
    fn default() -> Self {
        Self::Zstandard(1)
    }
}

/// A homogeneous column of values. JSON strings are already serialized objects.
pub enum AvroValues<'a> {
    Doubles(&'a [f64]),
    Integers(&'a [i64]),
    /// Stored as signed Avro longs with the same bits as the unsigned input.
    Unsigned(&'a [u64]),
    Strings(&'a [String]),
    DoubleArrays(&'a [Vec<f64>]),
    StringArrays(&'a [Vec<String>]),
    Json(&'a [String]),
}

// Limit each record by both point count and encoded value size. A single large
// value can exceed the target, but does not pull the rest of the column with it.
const RECORD_POINTS: usize = 16 * 1024;
const BLOCK_BYTES: usize = 1024 * 1024;

/// A buffered writer for Nominal time series. Call [`Self::flush`] before
/// releasing the destination to catch errors writing the last block.
///
/// ```
/// use nominal_streaming::avro::{AvroValues, AvroWriter};
///
/// let mut bytes = Vec::new();
/// let mut writer = AvroWriter::new(&mut bytes, None)?;
/// writer.write_batch("temperature", &[1_767_268_800_000_000_000],
///                    AvroValues::Doubles(&[23.5]), &Default::default())?;
/// writer.flush()?;
/// # Ok::<(), std::io::Error>(())
/// ```
pub struct AvroWriter<W: Write> {
    output: W,
    marker: [u8; 16],
    compressor: Option<zstd::bulk::Compressor<'static>>,
    block: Vec<u8>,
    records: usize,
    values: Vec<u8>,
    compressed: Vec<u8>,
    failed: bool,
}

impl<W: Write> AvroWriter<W> {
    /// Write the container header, optionally recording the source dataset RID.
    /// The default is Zstandard level 1 with up to two compression workers.
    pub fn new(output: W, dataset_rid: Option<&ResourceIdentifier>) -> io::Result<Self> {
        Self::with_codec(output, dataset_rid, AvroCodec::default())
    }

    /// Write the container header with the given compression settings.
    pub fn with_codec(
        mut output: W,
        dataset_rid: Option<&ResourceIdentifier>,
        codec: AvroCodec,
    ) -> io::Result<Self> {
        let (codec, compressor) = match codec {
            AvroCodec::Snappy => (Codec::Snappy, None),
            AvroCodec::Zstandard(level) => {
                // Split large blocks between two workers. Zstd handles inputs
                // below its minimum job size synchronously on the caller.
                let mut compressor = zstd::bulk::Compressor::new(level)?;
                compressor.multithread(2)?;
                compressor.set_parameter(zstd::zstd_safe::CParameter::JobSize(512 * 1024))?;
                compressor.include_checksum(true)?;
                (Codec::Zstandard, Some(compressor))
            }
        };
        // Let Apache Avro own schema serialization, metadata and marker generation.
        let mut header = apache_avro::Writer::with_codec(&CORE_AVRO_SCHEMA, Vec::new(), codec);
        if let Some(rid) = dataset_rid {
            header
                .add_user_metadata(DATASET_RID_METADATA_KEY.to_owned(), rid.to_string())
                .map_err(io::Error::other)?;
        }
        let header = header.into_inner().map_err(io::Error::other)?;
        let marker = *header
            .last_chunk::<16>()
            .expect("Avro header ends in a sync marker");
        output.write_all(&header)?;
        Ok(Self {
            output,
            marker,
            compressor,
            block: Vec::new(),
            records: 0,
            values: Vec::new(),
            compressed: Vec::new(),
            failed: false,
        })
    }

    /// Append one channel in input order. Timestamps are signed Unix nanoseconds.
    /// Both columns must have the same length. Large batches span multiple records.
    pub fn write_batch(
        &mut self,
        channel: &str,
        timestamps: &[i64],
        values: AvroValues<'_>,
        tags: &HashMap<String, String>,
    ) -> io::Result<()> {
        let times = timestamps.iter().copied().map(Ok);
        match values {
            AvroValues::Doubles(v) => self.append(channel, tags, times, v.iter().copied(), double),
            AvroValues::Integers(v) => {
                self.append(channel, tags, times, v.iter().copied(), integer)
            }
            AvroValues::Unsigned(v) => {
                self.append(channel, tags, times, v.iter().map(|&x| x as i64), integer)
            }
            AvroValues::Strings(v) => {
                self.append(channel, tags, times, v.iter().map(String::as_str), string)
            }
            AvroValues::DoubleArrays(v) => {
                self.append(channel, tags, times, v.iter().map(Vec::as_slice), doubles)
            }
            AvroValues::StringArrays(v) => {
                self.append(channel, tags, times, v.iter().map(Vec::as_slice), strings)
            }
            AvroValues::Json(v) => {
                self.append(channel, tags, times, v.iter().map(String::as_str), json)
            }
        }
    }

    /// Append a streaming series without copying its points or tags.
    pub fn write_series(&mut self, series: &Series) -> io::Result<()> {
        let name = series
            .channel
            .as_ref()
            .map_or("values", |c| c.name.as_str());
        let tags = &series.tags;
        match series.points.as_ref().and_then(|p| p.points_type.as_ref()) {
            Some(PointsType::DoublePoints(p)) => self.append(
                name,
                tags,
                p.points.iter().map(|p| nanos(p.timestamp)),
                p.points.iter().map(|p| p.value),
                double,
            ),
            Some(PointsType::IntegerPoints(p)) => self.append(
                name,
                tags,
                p.points.iter().map(|p| nanos(p.timestamp)),
                p.points.iter().map(|p| p.value),
                integer,
            ),
            Some(PointsType::Uint64Points(p)) => self.append(
                name,
                tags,
                p.points.iter().map(|p| nanos(p.timestamp)),
                p.points.iter().map(|p| p.value as i64),
                integer,
            ),
            Some(PointsType::StringPoints(p)) => self.append(
                name,
                tags,
                p.points.iter().map(|p| nanos(p.timestamp)),
                p.points.iter().map(|p| p.value.as_str()),
                string,
            ),
            Some(PointsType::StructPoints(p)) => self.append(
                name,
                tags,
                p.points.iter().map(|p| nanos(p.timestamp)),
                p.points.iter().map(|p| p.json_string.as_str()),
                json,
            ),
            Some(PointsType::ArrayPoints(p)) => match &p.array_type {
                Some(ArrayType::DoubleArrayPoints(p)) => self.append(
                    name,
                    tags,
                    p.points.iter().map(|p| nanos(p.timestamp)),
                    p.points.iter().map(|p| p.value.as_slice()),
                    doubles,
                ),
                Some(ArrayType::StringArrayPoints(p)) => self.append(
                    name,
                    tags,
                    p.points.iter().map(|p| nanos(p.timestamp)),
                    p.points.iter().map(|p| p.value.as_slice()),
                    strings,
                ),
                None => self.write_batch(name, &[], AvroValues::Doubles(&[]), tags),
            },
            None => self.write_batch(name, &[], AvroValues::Doubles(&[]), tags),
        }
    }

    fn append<T>(
        &mut self,
        name: &str,
        tags: &HashMap<String, String>,
        mut times: impl ExactSizeIterator<Item = io::Result<i64>>,
        mut values: impl ExactSizeIterator<Item = T>,
        encode: impl Fn(&mut Vec<u8>, T),
    ) -> io::Result<()> {
        self.check_state()?;
        if times.len() != values.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "timestamps and values must have the same length",
            ));
        }
        loop {
            // Build the values array first so variable-width records can be
            // bounded before writing either array's count.
            self.values.clear();
            let mut count = 0;
            for value in values.by_ref().take(RECORD_POINTS) {
                encode(&mut self.values, value);
                count += 1;
                if self.values.len() >= BLOCK_BYTES {
                    break;
                }
            }
            let out = &mut self.block;
            let start = out.len();
            text(out, name);
            start_collection(out, count);
            for timestamp in times.by_ref().take(count) {
                match timestamp {
                    Ok(t) => timestamp_ns(out, t),
                    Err(e) => {
                        out.truncate(start);
                        return Err(e);
                    }
                }
            }
            out.push(0);
            start_collection(out, count);
            out.extend_from_slice(&self.values);
            out.push(0);
            start_collection(out, tags.len());
            for (key, value) in tags {
                text(out, key);
                text(out, value);
            }
            out.push(0);
            self.records += 1;
            if out.len() >= BLOCK_BYTES {
                self.write_block()?;
            }
            if values.len() == 0 {
                return Ok(());
            }
        }
    }

    fn check_state(&self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other("Avro writer failed on a previous write"));
        }
        Ok(())
    }

    fn write_block(&mut self) -> io::Result<()> {
        // A short write can leave an incomplete block. Never retry it or
        // acknowledge later requests on a damaged file.
        self.failed = true;
        let data = if let Some(compressor) = &mut self.compressor {
            self.compressed.clear();
            self.compressed
                .reserve(zstd::compress_bound(self.block.len()));
            compressor.compress_to_buffer(&self.block, &mut self.compressed)?;
            &self.compressed
        } else {
            Codec::Snappy
                .compress(&mut self.block)
                .map_err(io::Error::other)?;
            &self.block
        };
        let mut prefix = Vec::with_capacity(20);
        long(&mut prefix, self.records as i64);
        long(&mut prefix, data.len() as i64);
        self.output.write_all(&prefix)?;
        self.output.write_all(data)?;
        self.output.write_all(&self.marker)?;
        self.block.clear();
        self.records = 0;
        self.failed = false;
        Ok(())
    }

    /// Write all pending records and flush the destination. This does not call fsync.
    pub fn flush(&mut self) -> io::Result<()> {
        self.check_state()?;
        if self.records != 0 {
            self.write_block()?;
        }
        self.output.flush().inspect_err(|_| self.failed = true)
    }
}

impl<W: Write> Drop for AvroWriter<W> {
    fn drop(&mut self) {
        if !self.failed && self.records != 0 {
            if let Err(error) = self.flush() {
                tracing::warn!(%error, "failed to flush Avro writer on drop");
            }
        }
    }
}

fn nanos(timestamp: Option<Timestamp>) -> io::Result<i64> {
    let t = timestamp
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing point timestamp"))?;
    // Preserve the low 64 bits of unsigned timestamps as in the release writer.
    Ok(t.seconds
        .wrapping_mul(1_000_000_000)
        .wrapping_add(i64::from(t.nanos)))
}

// Contemporary Unix nanoseconds take exactly nine bytes. Emit the
// continuation bytes together with one capacity check on this hot path.
fn timestamp_ns(out: &mut Vec<u8>, value: i64) {
    if !(1 << 55..1 << 62).contains(&value) {
        return long(out, value);
    }
    let mut bits = (value as u64) << 1;
    let mut bytes = [0; 9];
    for byte in &mut bytes[..8] {
        *byte = bits as u8 | 128;
        bits >>= 7;
    }
    bytes[8] = bits as u8;
    out.extend_from_slice(&bytes);
}

// Avro longs are zigzag-encoded unsigned base-128 varints.
fn long(out: &mut Vec<u8>, value: i64) {
    let mut bits = ((value << 1) ^ (value >> 63)) as u64;
    while bits >= 128 {
        out.push(bits as u8 | 128);
        bits >>= 7;
    }
    out.push(bits as u8);
}

// Empty arrays and maps consist solely of the terminating zero.
fn start_collection(out: &mut Vec<u8>, count: usize) {
    if count > 0 {
        long(out, count as i64);
    }
}

fn text(out: &mut Vec<u8>, value: &str) {
    long(out, value.len() as i64);
    out.extend_from_slice(value.as_bytes());
}

// Union discriminants are zigzag-encoded branch indices in CORE_SCHEMA_STR.
fn double(out: &mut Vec<u8>, value: f64) {
    out.push(0);
    out.extend_from_slice(&value.to_le_bytes());
}

fn string(out: &mut Vec<u8>, value: &str) {
    out.push(2);
    text(out, value);
}

fn integer(out: &mut Vec<u8>, value: i64) {
    out.push(4);
    long(out, value);
}

fn doubles(out: &mut Vec<u8>, values: &[f64]) {
    out.push(6);
    start_collection(out, values.len());
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out.push(0);
}

fn strings(out: &mut Vec<u8>, values: &[String]) {
    out.push(8);
    start_collection(out, values.len());
    for v in values {
        text(out, v);
    }
    out.push(0);
}

fn json(out: &mut Vec<u8>, value: &str) {
    out.push(10);
    text(out, value);
}

#[cfg(test)]
mod tests {
    use apache_avro::types::Value;
    use apache_avro::Reader;

    use super::*;

    #[test]
    fn bad_lengths_leave_the_writer_usable_and_signed_longs_round_trip() {
        let mut bytes = Vec::new();
        let tags = HashMap::new();
        let times = [i64::MIN, -1, 0, 1 << 55, 1 << 62, i64::MAX];
        {
            let mut writer = AvroWriter::new(&mut bytes, None).unwrap();
            let err = writer
                .write_batch("bad", &times, AvroValues::Integers(&[]), &tags)
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
            writer
                .write_batch("ok", &times, AvroValues::Integers(&times), &tags)
                .unwrap();
        }
        let mut reader = Reader::new(bytes.as_slice()).unwrap();
        assert_eq!(reader.writer_schema(), &*CORE_AVRO_SCHEMA);
        let Value::Record(fields) = reader.next().unwrap().unwrap() else {
            panic!("expected an AvroStream record");
        };
        assert_eq!(fields[1].1, Value::Array(times.map(Value::Long).into()));
        assert_eq!(
            fields[2].1,
            Value::Array(
                times
                    .map(|v| Value::Union(2, Box::new(Value::Long(v))))
                    .into()
            )
        );
        assert!(reader.next().is_none());
    }

    #[test]
    fn partial_block_write_is_terminal() {
        // Leave room for the header and only the beginning of the first block.
        let mut header = Vec::new();
        AvroWriter::new(&mut header, None).unwrap();
        let mut buffer = vec![0; header.len() + 5];
        let mut writer = AvroWriter::new(buffer.as_mut_slice(), None).unwrap();
        let tags = HashMap::new();
        writer
            .write_batch("ch", &[1], AvroValues::Doubles(&[2.5]), &tags)
            .unwrap();
        assert_eq!(writer.flush().unwrap_err().kind(), io::ErrorKind::WriteZero);
        assert!(writer
            .write_batch("ch", &[2], AvroValues::Doubles(&[3.5]), &tags)
            .is_err());
        assert!(writer.flush().is_err());
    }
}
