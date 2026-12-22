use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;

use nominal_streaming::avro::AvroCodec;
use nominal_streaming::avro::AvroValues;
use nominal_streaming::avro::AvroWriter;
use nominal_streaming::prelude::ResourceIdentifier;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::numeric_buffer;
use crate::point::reject_lossy_arrays;

/// Write batches directly to a Nominal Avro file.
#[pyclass(name = "AvroWriter", module = "nominal_streaming")]
pub struct PyAvroWriter {
    writer: Option<AvroWriter<File>>,
}

impl PyAvroWriter {
    fn open_writer(&mut self) -> PyResult<&mut AvroWriter<File>> {
        self.writer
            .as_mut()
            .ok_or_else(|| PyValueError::new_err("Avro writer is closed"))
    }
}

#[pymethods]
impl PyAvroWriter {
    #[new]
    #[pyo3(signature = (path, *, dataset_rid=None, overwrite=false, codec="zstandard"))]
    fn new(
        py: Python<'_>,
        path: PathBuf,
        dataset_rid: Option<String>,
        overwrite: bool,
        codec: &str,
    ) -> PyResult<Self> {
        let rid = dataset_rid
            .as_deref()
            .map(ResourceIdentifier::new)
            .transpose()
            .map_err(|_| PyValueError::new_err("invalid dataset RID"))?;
        let codec = match codec {
            "zstandard" => AvroCodec::default(),
            "snappy" => AvroCodec::Snappy,
            _ => return Err(PyValueError::new_err("codec must be zstandard or snappy")),
        };
        let writer = py.detach(|| {
            let output = if overwrite {
                File::create(path)?
            } else {
                File::create_new(path)?
            };
            AvroWriter::with_codec(output, rid.as_ref(), codec)
        })?;
        Ok(Self {
            writer: Some(writer),
        })
    }

    /// Append one channel. Timestamps are integer Unix nanoseconds.
    #[pyo3(signature = (channel, timestamps, values, *, kind="double", tags=None))]
    fn write_batch(
        &mut self,
        py: Python<'_>,
        channel: String,
        timestamps: &Bound<'_, PyAny>,
        values: &Bound<'_, PyAny>,
        kind: &str,
        tags: Option<HashMap<String, String>>,
    ) -> PyResult<()> {
        let writer = self.open_writer()?;
        reject_lossy_arrays(timestamps)?;
        reject_lossy_arrays(values)?;
        let timestamps = numeric_buffer::longs(timestamps)?;
        if timestamps.len() != values.len()? {
            return Err(PyValueError::new_err(
                "timestamps and values must have the same length",
            ));
        }
        let tags = tags.unwrap_or_default();
        // Every column is owned before releasing the GIL. No Python objects or
        // buffer borrows survive into encoding, compression or disk I/O.
        let mut write =
            |column| py.detach(|| writer.write_batch(&channel, &timestamps, column, &tags));
        match kind {
            "double" => {
                let data = match numeric_buffer::floats(values)? {
                    Some(data) => data,
                    None => values.extract()?,
                };
                write(AvroValues::Doubles(&data))
            }
            "int64" => write(AvroValues::Integers(&numeric_buffer::longs(values)?)),
            "uint64" => {
                let data = match numeric_buffer::timestamps(values)? {
                    Some(data) => data,
                    None => values.extract()?,
                };
                write(AvroValues::Unsigned(&data))
            }
            "string" => write(AvroValues::Strings(&values.extract::<Vec<_>>()?)),
            "json" => write(AvroValues::Json(&values.extract::<Vec<_>>()?)),
            "double_array" => write(AvroValues::DoubleArrays(&values.extract::<Vec<_>>()?)),
            "string_array" => write(AvroValues::StringArrays(&values.extract::<Vec<_>>()?)),
            _ => return Err(PyValueError::new_err("unknown Avro value kind")),
        }?;
        Ok(())
    }

    /// Write all pending records to the file.
    fn flush(&mut self, py: Python<'_>) -> PyResult<()> {
        let writer = self.open_writer()?;
        py.detach(|| writer.flush())?;
        Ok(())
    }

    /// Flush and close the file. Repeated calls have no effect.
    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        if let Some(mut writer) = self.writer.take() {
            py.detach(move || writer.flush())?;
        }
        Ok(())
    }

    fn __enter__(mut slf: PyRefMut<'_, Self>) -> PyResult<PyRefMut<'_, Self>> {
        slf.open_writer()?;
        Ok(slf)
    }

    fn __exit__(
        &mut self,
        py: Python<'_>,
        _ty: Py<PyAny>,
        _error: Py<PyAny>,
        _traceback: Py<PyAny>,
    ) -> PyResult<()> {
        self.close(py)
    }
}
