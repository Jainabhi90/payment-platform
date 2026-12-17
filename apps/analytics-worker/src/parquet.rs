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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartManifest {
    pub sha256: [u8; 32],
    pub row_count: usize,
    /// Exact INR minor-unit sum per monetary column, including zero for empty columns.
    pub totals: Totals,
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
    let mut writer = ArrowWriter::try_new(Vec::new(), schema(dataset), Some(properties))
        .map_err(|_| E::Parquet)?;
    for batch in batches {
        add_totals(&mut totals, validate_batch(scope, dataset, batch)?)?;
        row_count = row_count
            .checked_add(batch.num_rows())
            .ok_or(E::InputLimit)?;
        writer.write(batch).map_err(|_| E::Parquet)?;
    }
    let bytes = Bytes::from(writer.into_inner().map_err(|_| E::Parquet)?);
    let manifest = PartManifest {
        sha256: digest(&bytes),
        row_count,
        totals,
    };
    let mut decoded = Vec::new();
    decode_part(scope, dataset, &manifest, bytes.clone(), |batch| {
        decoded.push(batch);
        Ok(())
    })?;
    let expected =
        arrow::compute::concat_batches(&schema(dataset), batches).map_err(|_| E::Data)?;
    let decoded =
        arrow::compute::concat_batches(&schema(dataset), &decoded).map_err(|_| E::Data)?;
    if expected != decoded {
        return Err(E::Data);
    }
    Ok(EncodedPart { manifest, bytes })
}

pub(crate) fn decode_part(
    scope: TenantContext,
    dataset: Dataset,
    manifest: &PartManifest,
    bytes: Bytes,
    mut visit: impl FnMut(RecordBatch) -> Result<(), E>,
) -> Result<(), E> {
    if digest(&bytes) != manifest.sha256 {
        return Err(E::Manifest);
    }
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
    for group in builder.metadata().row_groups() {
        if usize::try_from(group.num_rows()).map_or(true, |rows| rows > BATCH_ROWS)
            || group.columns().iter().any(|column| {
                column.compression() != Compression::UNCOMPRESSED || column.file_path().is_some()
            })
        {
            return Err(E::Parquet);
        }
    }
    let reader = builder
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|_| E::Parquet)?;
    let mut rows = 0usize;
    let mut totals = empty_totals(dataset);
    for batch in reader {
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

fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
