// Copyright (C) 2026 Ryan Daum <ryan.daum@gmail.com> This program is free
// software: you can redistribute it and/or modify it under the terms of the GNU
// Affero General Public License as published by the Free Software Foundation,
// version 3.
//
// This program is distributed in the hope that it will be useful, but WITHOUT
// ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
// FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more
// details.
//
// You should have received a copy of the GNU Affero General Public License along
// with this program. If not, see <https://www.gnu.org/licenses/>.

use crate::{
    error::JsonlError,
    model::{
        JSONL_FORMAT_NAME, JSONL_FORMAT_VERSION, JsonlEnd, JsonlHeader, JsonlObject, JsonlRecord,
        JsonlRuntime,
    },
};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use std::{
    fs::File,
    io::{BufRead, BufReader, BufWriter, Read, Write},
    path::Path,
};

/// Streaming line-by-line reader for `moo-jsonl` v3 files.
pub struct JsonlReader<R: BufRead> {
    reader: R,
    line_buf: String,
    line_no: usize,
    header: Option<JsonlHeader>,
    objects_seen: usize,
    saw_runtime: bool,
    saw_end: bool,
}

impl<R: BufRead> JsonlReader<R> {
    /// Open a streaming reader and immediately read and validate the `header` record.
    pub fn new(mut reader: R) -> Result<Self, JsonlError> {
        let mut line_buf = String::new();
        let mut line_no = 0usize;
        let header = loop {
            line_buf.clear();
            let read = reader.read_line(&mut line_buf)?;
            if read == 0 {
                return Err(JsonlError::MissingHeader);
            }
            line_no += 1;
            let trimmed = line_buf.trim();
            if trimmed.is_empty() {
                continue;
            }
            let record: JsonlRecord =
                serde_json::from_str(trimmed).map_err(|source| JsonlError::JsonParse {
                    line: line_no,
                    source,
                })?;
            match record {
                JsonlRecord::Header(header) => {
                    if header.format != JSONL_FORMAT_NAME {
                        return Err(JsonlError::InvalidFormat(header.format));
                    }
                    if header.version != JSONL_FORMAT_VERSION {
                        return Err(JsonlError::InvalidVersion(header.version));
                    }
                    break header;
                }
                other => {
                    return Err(JsonlError::UnexpectedRecord {
                        line: line_no,
                        detail: format!("expected 'header' record first, found {other:?}"),
                    });
                }
            }
        };

        Ok(Self {
            reader,
            line_buf,
            line_no,
            header: Some(header),
            objects_seen: 0,
            saw_runtime: false,
            saw_end: false,
        })
    }

    pub fn header(&self) -> &JsonlHeader {
        self.header.as_ref().expect("header validated on open")
    }

    /// Read the next non-header record. Returns `Ok(None)` only after a valid `end` record has
    /// been seen; reaching EOF before `end` returns `Err(JsonlError::MissingEnd)`.
    pub fn next_record(&mut self) -> Result<Option<JsonlRecord>, JsonlError> {
        if self.saw_end {
            // Ensure no stray non-whitespace records follow `end`.
            loop {
                self.line_buf.clear();
                let read = self.reader.read_line(&mut self.line_buf)?;
                if read == 0 {
                    return Ok(None);
                }
                self.line_no += 1;
                if !self.line_buf.trim().is_empty() {
                    return Err(JsonlError::UnexpectedRecord {
                        line: self.line_no,
                        detail: "unexpected trailing data after 'end' record".to_string(),
                    });
                }
            }
        }

        loop {
            self.line_buf.clear();
            let read = self.reader.read_line(&mut self.line_buf)?;
            if read == 0 {
                return Err(JsonlError::MissingEnd {
                    objects: self.objects_seen,
                });
            }
            self.line_no += 1;
            let trimmed = self.line_buf.trim();
            if trimmed.is_empty() {
                continue;
            }
            let record: JsonlRecord =
                serde_json::from_str(trimmed).map_err(|source| JsonlError::JsonParse {
                    line: self.line_no,
                    source,
                })?;
            match &record {
                JsonlRecord::Header(_) => {
                    return Err(JsonlError::UnexpectedRecord {
                        line: self.line_no,
                        detail: "duplicate 'header' record".to_string(),
                    });
                }
                JsonlRecord::Object(_) => {
                    self.objects_seen += 1;
                    return Ok(Some(record));
                }
                JsonlRecord::Runtime(_) => {
                    if self.saw_runtime {
                        return Err(JsonlError::UnexpectedRecord {
                            line: self.line_no,
                            detail: "multiple 'runtime' records are not allowed".to_string(),
                        });
                    }
                    self.saw_runtime = true;
                    return Ok(Some(record));
                }
                JsonlRecord::End(end) => {
                    if end.objects != self.objects_seen {
                        return Err(JsonlError::ObjectCountMismatch {
                            expected: end.objects,
                            actual: self.objects_seen,
                        });
                    }
                    self.saw_end = true;
                    return Ok(Some(record));
                }
                JsonlRecord::Unknown { .. } => {
                    return Ok(Some(record));
                }
            }
        }
    }
}

/// Streaming line-by-line writer for `moo-jsonl` v3 files.
pub struct JsonlWriter<W: Write> {
    writer: W,
    objects_written: usize,
    wrote_header: bool,
    wrote_runtime: bool,
    wrote_end: bool,
}

impl<W: Write> JsonlWriter<W> {
    pub fn new(writer: W) -> Self {
        Self {
            writer,
            objects_written: 0,
            wrote_header: false,
            wrote_runtime: false,
            wrote_end: false,
        }
    }

    pub fn write_header(&mut self, header: &JsonlHeader) -> Result<(), JsonlError> {
        if self.wrote_header {
            return Err(JsonlError::UnexpectedRecord {
                line: 1,
                detail: "header already written".to_string(),
            });
        }
        self.write_record(&JsonlRecord::Header(header.clone()))?;
        self.wrote_header = true;
        Ok(())
    }

    pub fn write_object(&mut self, object: &JsonlObject) -> Result<(), JsonlError> {
        if !self.wrote_header || self.wrote_end {
            return Err(JsonlError::UnexpectedRecord {
                line: 0,
                detail: "object must be written after header and before end".to_string(),
            });
        }
        self.write_record(&JsonlRecord::Object(Box::new(object.clone())))?;
        self.objects_written += 1;
        Ok(())
    }

    pub fn write_runtime(&mut self, runtime: &JsonlRuntime) -> Result<(), JsonlError> {
        if !self.wrote_header || self.wrote_end || self.wrote_runtime {
            return Err(JsonlError::UnexpectedRecord {
                line: 0,
                detail: "at most one runtime record may be written before end".to_string(),
            });
        }
        self.write_record(&JsonlRecord::Runtime(runtime.clone()))?;
        self.wrote_runtime = true;
        Ok(())
    }

    pub fn finish(mut self) -> Result<W, JsonlError> {
        if !self.wrote_header {
            return Err(JsonlError::MissingHeader);
        }
        if !self.wrote_end {
            self.write_record(&JsonlRecord::End(JsonlEnd {
                objects: self.objects_written,
            }))?;
            self.wrote_end = true;
        }
        self.writer.flush()?;
        Ok(self.writer)
    }

    fn write_record(&mut self, record: &JsonlRecord) -> Result<(), JsonlError> {
        serde_json::to_writer(&mut self.writer, record)?;
        self.writer.write_all(b"\n")?;
        Ok(())
    }
}

/// Open a JSONL file for reading, automatically decompressing gzip when the file starts with the
/// gzip magic bytes (`0x1f 0x8b`).
pub fn open_jsonl_reader(path: &Path) -> Result<Box<dyn BufRead>, JsonlError> {
    let mut file = File::open(path)?;
    let mut magic = [0u8; 2];
    let n = file.read(&mut magic)?;
    let file = File::open(path)?;
    if n == 2 && magic == [0x1f, 0x8b] {
        Ok(Box::new(BufReader::new(GzDecoder::new(file))))
    } else {
        Ok(Box::new(BufReader::new(file)))
    }
}

/// Returns `true` if `path` ends with `.gz`.
pub fn path_is_gzip(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("gz"))
}

/// Create a writer for a file path, using gzip compression when `gzip` is true.
pub fn open_jsonl_writer(path: &Path, gzip: bool) -> Result<Box<dyn Write>, JsonlError> {
    let file = File::create(path)?;
    let buf = BufWriter::new(file);
    if gzip {
        Ok(Box::new(GzEncoder::new(buf, Compression::default())))
    } else {
        Ok(Box::new(buf))
    }
}
