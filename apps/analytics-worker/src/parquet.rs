use std::{
    collections::BTreeMap,
    io::{self, Write},
};

use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use domain::TenantContext;
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::{Compression, Encoding},
    file::properties::WriterProperties,
};
use sha2::{Digest, Sha256};

use crate::{
    AnalyticsError as E,
    schema::{Dataset, Totals, add_totals, empty_totals, schema, validate_batch},
};

pub(crate) const BATCH_ROWS: usize = 1024;
pub const MAX_PART_ROWS: usize = 65_536;
pub const MAX_PART_BYTES: usize = 32 * 1024 * 1024;
const MAX_FOOTER_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartManifest {
    pub sha256: [u8; 32],
    pub file_size_bytes: usize,
    pub row_count: usize,
    /// Exact INR minor-unit sum per monetary column, including zero for empty columns.
    pub totals: Totals,
}

impl PartManifest {
    /// Convert a validated export receipt. The canonical row digest is a separate value.
    pub fn from_export_receipt(
        dataset: Dataset,
        file_sha256: &str,
        file_size_bytes: i64,
        row_count: i64,
        currency_sums: &BTreeMap<String, i128>,
    ) -> Result<Self, E> {
        let mut sha256 = [0; 32];
        if file_sha256.len() != 64
            || !file_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(E::Manifest);
        }
        for (index, byte) in sha256.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&file_sha256[index * 2..index * 2 + 2], 16)
                .map_err(|_| E::Manifest)?;
        }
        let file_size_bytes = usize::try_from(file_size_bytes).map_err(|_| E::Manifest)?;
        let row_count = usize::try_from(row_count).map_err(|_| E::Manifest)?;
        let mut totals = empty_totals(dataset);
        match dataset {
            Dataset::PaymentIntents | Dataset::MoneyEvents | Dataset::Refunds => {
                let sum = currency_sums
                    .get("INR")
                    .filter(|_| currency_sums.len() == 1)
                    .ok_or(E::Manifest)?;
                totals.insert("amount_minor".into(), *sum);
            }
            Dataset::PaymentAttempts if currency_sums.is_empty() => {}
            _ => return Err(E::Manifest),
        }
        let part = Self {
            sha256,
            file_size_bytes,
            row_count,
            totals,
        };
        part.check_size(file_size_bytes)?;
        Ok(part)
    }

    pub(crate) fn check_size(&self, actual_bytes: usize) -> Result<(), E> {
        if self.row_count > MAX_PART_ROWS || actual_bytes > MAX_PART_BYTES {
            return Err(E::InputLimit);
        }
        if actual_bytes != self.file_size_bytes || actual_bytes < 12 {
            return Err(E::Manifest);
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct EncodedPart {
    manifest: PartManifest,
    bytes: Bytes,
}

impl EncodedPart {
    pub fn manifest(&self) -> &PartManifest {
        &self.manifest
    }
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

pub fn encode_part(
    scope: TenantContext,
    dataset: Dataset,
    batches: &[RecordBatch],
) -> Result<EncodedPart, E> {
    let mut row_count = 0usize;
    let mut totals = empty_totals(dataset);
    let properties = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .set_encoding(Encoding::PLAIN)
        .set_max_row_group_row_count(Some(BATCH_ROWS))
        .build();
    let mut buffer = PartBuffer::default();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema(dataset), Some(properties))
        .map_err(|_| E::Parquet)?;
    for batch in batches {
        row_count = row_count
            .checked_add(batch.num_rows())
            .filter(|rows| *rows <= MAX_PART_ROWS)
            .ok_or(E::InputLimit)?;
        add_totals(&mut totals, validate_batch(scope, dataset, batch)?)?;
        if writer.write(batch).is_err() {
            drop(writer);
            return Err(buffer.error.unwrap_or(E::Parquet));
        }
    }
    if writer.close().is_err() {
        return Err(buffer.error.unwrap_or(E::Parquet));
    }
    let bytes = Bytes::from(buffer.bytes);
    let manifest = PartManifest {
        sha256: digest(&bytes),
        file_size_bytes: bytes.len(),
        row_count,
        totals,
    };
    let mut expected = batches.iter().filter(|batch| batch.num_rows() != 0);
    let mut source = expected.next();
    let mut offset = 0;
    visit_part(scope, dataset, &manifest, bytes.clone(), |batch| {
        let mut decoded = 0;
        while decoded < batch.num_rows() {
            let original = source.ok_or(E::Data)?;
            let length = (original.num_rows() - offset).min(batch.num_rows() - decoded);
            if original.slice(offset, length) != batch.slice(decoded, length) {
                return Err(E::Data);
            }
            offset += length;
            decoded += length;
            if offset == original.num_rows() {
                source = expected.next();
                offset = 0;
            }
        }
        Ok(())
    })?;
    if source.is_some() {
        return Err(E::Data);
    }
    Ok(EncodedPart { manifest, bytes })
}

#[derive(Default)]
struct PartBuffer {
    bytes: Vec<u8>,
    error: Option<E>,
}

impl Write for PartBuffer {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        if input.len() > MAX_PART_BYTES - self.bytes.len() {
            self.error = Some(E::InputLimit);
        } else if self.bytes.len() + input.len() > self.bytes.capacity() {
            let capacity = (self.bytes.len() + input.len())
                .max(self.bytes.capacity().saturating_mul(2))
                .min(MAX_PART_BYTES);
            if self
                .bytes
                .try_reserve_exact(capacity - self.bytes.len())
                .is_err()
            {
                self.error = Some(E::MemoryLimit);
            }
        }
        if self.error.is_some() {
            return Err(io::Error::other("analytics part budget"));
        }
        self.bytes.extend_from_slice(input);
        Ok(input.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Visit validated Arrow batches of at most 1,024 rows. Use the batches only if this
/// returns success, since file-level totals can only be checked after the last batch.
pub fn visit_part(
    scope: TenantContext,
    dataset: Dataset,
    manifest: &PartManifest,
    bytes: Bytes,
    visit: impl FnMut(RecordBatch) -> Result<(), E>,
) -> Result<(), E> {
    decode_part(scope, dataset, manifest, bytes, || Ok(()), visit)
}

pub(crate) fn decode_part(
    scope: TenantContext,
    dataset: Dataset,
    manifest: &PartManifest,
    bytes: Bytes,
    check: impl Fn() -> Result<(), E>,
    mut visit: impl FnMut(RecordBatch) -> Result<(), E>,
) -> Result<(), E> {
    check()?;
    manifest.check_size(bytes.len())?;
    if digest(&bytes) != manifest.sha256 {
        return Err(E::Manifest);
    }
    check()?;
    let data_end = footer_start(&bytes)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|_| E::Parquet)?;
    let declared_schema = builder.schema().clone();
    if declared_schema != schema(dataset) {
        return Err(E::Schema);
    }
    if usize::try_from(builder.metadata().file_metadata().num_rows()).ok()
        != Some(manifest.row_count)
    {
        return Err(E::Manifest);
    }
    if builder.metadata().num_row_groups() > MAX_PART_ROWS.div_ceil(BATCH_ROWS) {
        return Err(E::Parquet);
    }
    let mut group_rows = 0usize;
    let mut ranges = Vec::new();
    for group in builder.metadata().row_groups() {
        check()?;
        let rows = usize::try_from(group.num_rows()).map_err(|_| E::Parquet)?;
        if !(1..=BATCH_ROWS).contains(&rows) {
            return Err(E::Parquet);
        }
        group_rows += rows;
        for column in group.columns() {
            let start = usize::try_from(column.data_page_offset()).map_err(|_| E::Parquet)?;
            let size = usize::try_from(column.compressed_size()).map_err(|_| E::Parquet)?;
            let end = start.checked_add(size).ok_or(E::Parquet)?;
            if column.compression() != Compression::UNCOMPRESSED
                || column.file_path().is_some()
                || column.dictionary_page_offset().is_some()
                || column
                    .encodings()
                    .any(|encoding| !matches!(encoding, Encoding::PLAIN | Encoding::RLE))
                || column.compressed_size() != column.uncompressed_size()
                || column.num_values() != group.num_rows()
                || start < 4
                || size == 0
                || end > data_end
            {
                return Err(E::Parquet);
            }
            ranges.push((start, end));
        }
    }
    ranges.sort_unstable();
    if group_rows != manifest.row_count || ranges.windows(2).any(|pair| pair[0].1 > pair[1].0) {
        return Err(E::Parquet);
    }
    let mut reader = builder
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|_| E::Parquet)?;
    let mut rows = 0usize;
    let mut totals = empty_totals(dataset);
    loop {
        check()?;
        let Some(batch) = reader.next() else { break };
        // The projected reader omits file-level Arrow metadata on its emitted batches.
        // Reattach the already verified declaration after checking field compatibility.
        let batch = batch
            .map_err(|_| E::Parquet)?
            .with_schema(declared_schema.clone())
            .map_err(|_| E::Schema)?;
        rows = rows.checked_add(batch.num_rows()).ok_or(E::InputLimit)?;
        if rows > manifest.row_count {
            return Err(E::Manifest);
        }
        add_totals(&mut totals, validate_batch(scope, dataset, &batch)?)?;
        visit(batch)?;
    }
    if rows != manifest.row_count || totals != manifest.totals {
        return Err(E::Manifest);
    }
    Ok(())
}

fn footer_start(bytes: &[u8]) -> Result<usize, E> {
    let footer = bytes.len() - 8;
    if !bytes.starts_with(b"PAR1") || !bytes.ends_with(b"PAR1") {
        return Err(E::Parquet);
    }
    let length = u32::from_le_bytes(
        bytes[footer..footer + 4]
            .try_into()
            .map_err(|_| E::Parquet)?,
    );
    let length = usize::try_from(length).map_err(|_| E::Parquet)?;
    footer
        .checked_sub(length)
        .filter(|start| *start >= 4 && (1..=MAX_FOOTER_BYTES).contains(&length))
        .ok_or(E::Parquet)
}

fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
