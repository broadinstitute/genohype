//! Point reads from Hail MatrixTables (`.mt` directories).
//!
//! A MatrixTable stores row fields in `rows/rows`, the per-row entries array
//! in `entries/rows` and column fields in `cols/rows`. Rows and entries share
//! one B-tree index at `<mt>/index`; each leaf annotation carries the entries
//! record offset in the field named by the entries index spec's
//! `_offsetField` (`entries_offset`).
//!
//! [`MatrixTableSource`] reads one row's entries with:
//! 1. a locus-aware partition lookup over the row range bounds (no I/O),
//!    skipping partitions whose `partition_counts` entry is zero;
//! 2. a cached, byte-bounded per-partition index reader;
//! 3. a single sized GET covering the record, bounded by the next record's
//!    offset plus one compressed-block allowance (or to EOF for the last
//!    record), retried once to EOF if the bounded bytes were too short.
//!
//! Only `IndexedRVDSpec2` rows/entries components are supported; anything
//! else fails closed at open. Source snapshots are not supported for
//! MatrixTables.

use crate::codec::{ETypeParser, EncodedType, EncodedValue};
use crate::hail_adapter::decode_record_at;
use crate::index::{annotation_offset, IndexReader};
use crate::io::{is_cloud_path, join_path, range_read_exact_or_tail, resolve_rel_path};
use crate::metadata::{
    parse_metadata_at, BufferSpec, CacheOptions, IndexSpec, Interval, MetadataCache,
    RVDComponentSpec, TableMetadata,
};
use crate::{HailError, Result};
use once_cell::sync::OnceCell;
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::io::Read;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;
use tracing::{debug, info_span, warn};

/// Default byte budget for decoded per-partition index readers.
pub const DEFAULT_INDEX_CACHE_BYTES: u64 = 256 * 1024 * 1024;

/// Allowance (bytes) added past the start of the block that holds the next
/// record when that record does not start on a block boundary: one framed,
/// compressed block (length prefix + size prefix + worst-case compressed size).
fn compressed_block_allowance(spec: &BufferSpec) -> u64 {
    fn block_size(spec: &BufferSpec) -> Option<usize> {
        match spec {
            BufferSpec::ZstdBlock { block_size, .. }
            | BufferSpec::LZ4HCBlock { block_size, .. } => Some(*block_size),
            BufferSpec::Blocking { child, .. } | BufferSpec::LEB128 { child } => block_size(child),
            BufferSpec::StreamBlock => None,
        }
    }
    let block = block_size(spec).unwrap_or(64 * 1024) as u64;
    // zstd/lz4 worst case expansion is well under 1/128 + a small constant.
    block + block / 128 + 1024 + 8
}

/// Compute the compressed byte range `[start, end)` that contains the record
/// at virtual offset `record_vo`, given the virtual offset of the next record
/// in the same partition file (if any). `None` end means "to EOF".
pub fn record_byte_range(
    record_vo: i64,
    next_vo: Option<i64>,
    allowance: u64,
) -> (u64, Option<u64>) {
    let start = (record_vo as u64) >> 16;
    let end = next_vo.map(|next| {
        let next_block = (next as u64) >> 16;
        let next_local = (next as u64) & 0xFFFF;
        let end = if next_local == 0 {
            next_block
        } else {
            next_block + allowance
        };
        if end <= start {
            start + allowance
        } else {
            end
        }
    });
    (start, end)
}

/// Extra bytes fetched past the original bound when a bounded record read
/// turned out to be too short.
const SHORT_READ_RETRY_EXTRA: u64 = 8 * 1024 * 1024;

/// Whether a decode error means the input ran out (as opposed to corrupt or
/// undecodable data).
fn is_short_read_error(error: &HailError) -> bool {
    match error {
        HailError::UnexpectedEof => true,
        HailError::Io(io) => io.kind() == std::io::ErrorKind::UnexpectedEof,
        HailError::InvalidFormat(message) => message.starts_with("truncated StreamBlock"),
        _ => false,
    }
}

/// Fetch the byte range for one record and decode it.
///
/// A bounded fetch is retried once — with a window extended by
/// [`SHORT_READ_RETRY_EXTRA`], never to EOF — only when decoding ran out of
/// input *and* the first fetch returned the full window (so more bytes
/// exist). Any other decode error propagates immediately. Records without a
/// successor are fetched to EOF in the first place.
fn fetch_and_decode_record<F>(
    mut fetch: F,
    source: &str,
    record_vo: i64,
    next_vo: Option<i64>,
    allowance: u64,
    buffer_spec: &BufferSpec,
    record_type: &EncodedType,
) -> Result<EncodedValue>
where
    F: FnMut(u64, Option<u64>) -> Result<bytes::Bytes>,
{
    let (start, end) = record_byte_range(record_vo, next_vo, allowance);
    let local = (record_vo as u64 & 0xFFFF) as usize;
    let bytes = fetch(start, end)?;
    let fetched = bytes.len() as u64;
    let error = match decode_record_at(std::io::Cursor::new(bytes), local, buffer_spec, record_type)
    {
        Ok(value) => return Ok(value),
        Err(error) => error,
    };
    let Some(end) = end else {
        return Err(error);
    };
    if !is_short_read_error(&error) || fetched < end - start {
        return Err(error);
    }
    let retry_end = end + SHORT_READ_RETRY_EXTRA;
    warn!(
        source, start, end, retry_end, %error,
        "bounded MatrixTable record read was too short; retrying with a larger window"
    );
    let bytes = fetch(start, Some(retry_end))?;
    decode_record_at(std::io::Cursor::new(bytes), local, buffer_spec, record_type)
}

/// One position in Hail's row-key order: contig rank (from bound order),
/// position, and optionally alleles (only when a bound includes them).
#[derive(Debug, Clone, PartialEq)]
struct KeyPoint {
    rank: u32,
    position: i32,
    alleles: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
struct PartitionBound {
    /// `None` = unbounded.
    start: Option<KeyPoint>,
    end: Option<KeyPoint>,
    include_start: bool,
    include_end: bool,
}

/// Compact locus partitioner built from an `IndexedRVDSpec2`'s range bounds.
///
/// Contig ranks come from the order in which contigs first appear while
/// walking the (sorted) bounds, so the order matches the reference genome for
/// every contig that appears in a bound — including alt/HLA contigs, which a
/// fixed chr1..chrM table cannot order.
#[derive(Debug, Clone)]
pub struct LocusPartitioner {
    contig_rank: HashMap<String, u32>,
    contig_names: Vec<String>,
    bounds: Vec<PartitionBound>,
}

fn alleles_cmp(a: &[String], b: &[String]) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        match x.cmp(y) {
            Ordering::Equal => continue,
            other => return other,
        }
    }
    a.len().cmp(&b.len())
}

/// Compare a full key against a (possibly prefix) bound point. `Equal` means
/// the key matches the point on every field the point specifies.
fn cmp_key_point(key: &KeyPoint, point: &KeyPoint) -> Ordering {
    key.rank
        .cmp(&point.rank)
        .then(key.position.cmp(&point.position))
        .then_with(|| match (&key.alleles, &point.alleles) {
            (Some(k), Some(p)) => alleles_cmp(k, p),
            _ => Ordering::Equal,
        })
}

impl LocusPartitioner {
    /// Build from Hail range bounds whose endpoints are `{locus: {contig,
    /// position}[, alleles]}` structs (or `{}` for unbounded).
    pub fn from_bounds(bounds: &[Interval]) -> Result<Self> {
        let mut contig_rank: HashMap<String, u32> = HashMap::new();
        let mut contig_names: Vec<String> = Vec::new();
        let mut point = |value: &Value| -> Result<Option<KeyPoint>> {
            let Some(locus) = value.get("locus") else {
                return Ok(None);
            };
            if locus.is_null() {
                return Ok(None);
            }
            let contig = locus.get("contig").and_then(Value::as_str).ok_or_else(|| {
                HailError::InvalidFormat(format!("range bound locus has no contig: {value}"))
            })?;
            let position = locus
                .get("position")
                .and_then(Value::as_i64)
                .and_then(|p| i32::try_from(p).ok())
                .ok_or_else(|| {
                    HailError::InvalidFormat(format!("range bound locus has no position: {value}"))
                })?;
            let rank = match contig_rank.get(contig) {
                Some(rank) => *rank,
                None => {
                    let rank = contig_names.len() as u32;
                    contig_rank.insert(contig.to_string(), rank);
                    contig_names.push(contig.to_string());
                    rank
                }
            };
            let alleles = value.get("alleles").and_then(Value::as_array).map(|arr| {
                arr.iter()
                    .map(|a| a.as_str().unwrap_or_default().to_string())
                    .collect()
            });
            Ok(Some(KeyPoint {
                rank,
                position,
                alleles,
            }))
        };
        let mut compact = Vec::with_capacity(bounds.len());
        for bound in bounds {
            let start = point(&bound.start)?;
            let end = point(&bound.end)?;
            compact.push(PartitionBound {
                start,
                end,
                include_start: bound.include_start,
                include_end: bound.include_end,
            });
        }
        Ok(Self {
            contig_rank,
            contig_names,
            bounds: compact,
        })
    }

    pub fn n_partitions(&self) -> usize {
        self.bounds.len()
    }

    fn after_end(key: &KeyPoint, bound: &PartitionBound) -> bool {
        match &bound.end {
            None => false,
            Some(end) => match cmp_key_point(key, end) {
                Ordering::Greater => true,
                Ordering::Equal => !bound.include_end,
                Ordering::Less => false,
            },
        }
    }

    fn after_start(key: &KeyPoint, bound: &PartitionBound) -> bool {
        match &bound.start {
            None => true,
            Some(start) => match cmp_key_point(key, start) {
                Ordering::Greater => true,
                Ordering::Equal => bound.include_start,
                Ordering::Less => false,
            },
        }
    }

    /// Partitions whose bounds contain the key (usually zero or one).
    pub fn find(&self, contig: &str, position: i32, alleles: Option<&[String]>) -> Vec<usize> {
        let Some(&rank) = self.contig_rank.get(contig) else {
            return self.find_unranked_contig(contig);
        };
        let key = KeyPoint {
            rank,
            position,
            alleles: alleles.map(<[String]>::to_vec),
        };
        let first = self.bounds.partition_point(|b| Self::after_end(&key, b));
        let mut found = Vec::new();
        for (idx, bound) in self.bounds.iter().enumerate().skip(first) {
            if Self::after_start(&key, bound) && !Self::after_end(&key, bound) {
                found.push(idx);
            } else {
                break;
            }
        }
        found
    }

    /// A contig that appears in no bound endpoint can only lie strictly inside
    /// a contig-spanning partition. Place it using the standard chr1..chrM
    /// (or 1..MT) order relative to the spanning partition's endpoints.
    fn find_unranked_contig(&self, contig: &str) -> Vec<usize> {
        let Some(target) = crate::index::contig_sort_index(contig) else {
            debug!(contig, "contig absent from MatrixTable partition bounds");
            return Vec::new();
        };
        let std_index = |p: &Option<KeyPoint>| {
            p.as_ref()
                .and_then(|p| crate::index::contig_sort_index(&self.contig_names[p.rank as usize]))
        };
        self.bounds
            .iter()
            .enumerate()
            .filter(|(_, b)| {
                let (Some(s), Some(e)) = (&b.start, &b.end) else {
                    return false;
                };
                if s.rank == e.rank {
                    return false;
                }
                let before = std_index(&b.start).is_some_and(|s| s < target);
                let after = std_index(&b.end).is_none_or(|e| e > target);
                before && after
            })
            .map(|(idx, _)| idx)
            .collect()
    }
}

/// Parsed variant key fields used for partition lookup.
fn key_parts(key: &EncodedValue) -> Result<(String, i32, Vec<String>)> {
    let invalid = || {
        HailError::InvalidFormat(
            "MatrixTable key must be {locus: {contig, position}, alleles}".to_string(),
        )
    };
    let EncodedValue::Struct(fields) = key else {
        return Err(invalid());
    };
    let field = |name: &str| fields.iter().find(|(n, _)| n == name).map(|(_, v)| v);
    let EncodedValue::Struct(locus) = field("locus").ok_or_else(invalid)? else {
        return Err(invalid());
    };
    let locus_field = |name: &str| locus.iter().find(|(n, _)| n == name).map(|(_, v)| v);
    let contig = match locus_field("contig") {
        Some(EncodedValue::Binary(b)) => String::from_utf8_lossy(b).into_owned(),
        _ => return Err(invalid()),
    };
    let position = match locus_field("position") {
        Some(EncodedValue::Int32(p)) => *p,
        _ => return Err(invalid()),
    };
    let alleles = match field("alleles") {
        Some(EncodedValue::Array(items)) => items
            .iter()
            .map(|a| match a {
                EncodedValue::Binary(b) => Ok(String::from_utf8_lossy(b).into_owned()),
                _ => Err(invalid()),
            })
            .collect::<Result<Vec<_>>>()?,
        _ => return Err(invalid()),
    };
    Ok((contig, position, alleles))
}

/// Codec and type information for one RVD component.
#[derive(Debug, Clone)]
struct ComponentHandle {
    dir: String,
    buffer_spec: BufferSpec,
    record_type: EncodedType,
}

/// Result of [`MatrixTableSource::lookup_row`].
#[derive(Debug, Clone)]
pub struct MtRowHit {
    /// Decoded row struct (only when row fields were requested).
    pub row: Option<EncodedValue>,
    /// One element per column, in column order. Missing entries are `Null`.
    pub entries: Vec<EncodedValue>,
}

/// Read-only point access to a Hail MatrixTable.
pub struct MatrixTableSource {
    mt_path: String,
    metadata: TableMetadata,
    row_key: Vec<String>,
    rows: ComponentHandle,
    entries: ComponentHandle,
    /// Name of the single array field wrapping the entries in an entries record.
    entries_field: String,
    /// Element type of the entries array.
    entry_type: EncodedType,
    offset_field: String,
    index_spec: IndexSpec,
    index_dir: String,
    part_files: Arc<[String]>,
    partitioner: LocusPartitioner,
    partition_counts: Option<Vec<usize>>,
    cols_component: ComponentHandle,
    cols_part_files: Vec<String>,
    cols: OnceCell<Arc<Vec<EncodedValue>>>,
    index_cache: moka::sync::Cache<usize, Arc<IndexReader>>,
    index_loads: AtomicUsize,
    metadata_cache: Option<MetadataCache>,
    cache_opts: Option<CacheOptions>,
    block_allowance: u64,
}

impl std::fmt::Debug for MatrixTableSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MatrixTableSource")
            .field("mt_path", &self.mt_path)
            .field("n_partitions", &self.part_files.len())
            .finish_non_exhaustive()
    }
}

/// Read a whole (small) object: local file, or one GET to EOF for cloud paths.
fn read_whole(path: &str) -> Result<Vec<u8>> {
    if is_cloud_path(path) {
        match range_read_exact_or_tail(path, 0, None, None) {
            Ok(bytes) => Ok(bytes.to_vec()),
            Err(error) => {
                // A zero-length object cannot satisfy a ranged GET; fall back
                // to the general reader, which reports real errors faithfully.
                debug!(path, %error, "ranged whole-object read failed; using full reader");
                let mut reader = crate::io::get_reader(path)?;
                let mut data = Vec::new();
                reader.read_to_end(&mut data)?;
                Ok(data)
            }
        }
    } else {
        Ok(std::fs::read(path)?)
    }
}

impl MatrixTableSource {
    /// Open a MatrixTable with the default index cache budget.
    ///
    /// When `cache_opts` is enabled, small metadata files are cached on local
    /// disk keyed by their **component directory** (so `rows/rows` and
    /// `entries/rows` never collide).
    pub fn open(path: &str, cache_opts: Option<CacheOptions>) -> Result<Self> {
        Self::open_with_index_cache(path, cache_opts, DEFAULT_INDEX_CACHE_BYTES)
    }

    pub fn open_with_index_cache(
        path: &str,
        cache_opts: Option<CacheOptions>,
        index_cache_bytes: u64,
    ) -> Result<Self> {
        let _span = info_span!("MatrixTableSource::open", path).entered();
        let mt_path = path.trim_end_matches('/').to_string();
        let metadata_cache = cache_opts
            .as_ref()
            .filter(|o| o.enabled)
            .and_then(|_| MetadataCache::new());

        let fetch = |dir: &str, file: &str, cache_key: &str| -> Result<Vec<u8>> {
            let path = join_path(dir, file);
            match (&metadata_cache, &cache_opts) {
                (Some(cache), Some(opts)) if opts.enabled && is_cloud_path(&path) => {
                    cache.get_or_fetch(dir, cache_key, opts, || read_whole(&path))
                }
                _ => read_whole(&path),
            }
        };

        // Top-level metadata tells us where the components live.
        let top_bytes = fetch(&mt_path, "metadata.json.gz", "table_metadata.json.gz")?;
        let metadata: TableMetadata =
            parse_metadata_at(&top_bytes, &join_path(&mt_path, "metadata.json.gz"))?;
        let components = metadata.extra.get("components").ok_or_else(|| {
            HailError::InvalidFormat(format!("{mt_path} has no components in metadata"))
        })?;
        if metadata.extra.get("matrix_type").is_none() {
            return Err(HailError::InvalidFormat(format!(
                "{mt_path} is not a MatrixTable (no matrix_type in metadata)"
            )));
        }
        let component_dir = |name: &str, default: &str| -> String {
            let rel = components
                .get(name)
                .and_then(|c| c.get("rel_path"))
                .and_then(Value::as_str)
                .unwrap_or(default);
            join_path(&mt_path, rel)
        };
        let rows_dir = component_dir("rows", "rows/rows");
        let entries_dir = component_dir("entries", "entries/rows");
        let cols_dir = component_dir("cols", "cols/rows");

        // The three component specs are independent: fetch them concurrently.
        let load_spec = |dir: &str| -> Result<RVDComponentSpec> {
            let bytes = fetch(dir, "metadata.json.gz", "rows_metadata.json.gz")?;
            parse_metadata_at(&bytes, &join_path(dir, "metadata.json.gz"))
        };
        let (rows_spec, entries_spec, cols_spec) = std::thread::scope(|scope| {
            let rows = scope.spawn(|| load_spec(&rows_dir));
            let entries = scope.spawn(|| load_spec(&entries_dir));
            let cols = load_spec(&cols_dir);
            let join = |h: std::thread::ScopedJoinHandle<'_, Result<RVDComponentSpec>>| {
                h.join().unwrap_or_else(|_| {
                    Err(HailError::InvalidFormat(
                        "metadata loader thread panicked".to_string(),
                    ))
                })
            };
            (join(rows), join(entries), cols)
        });
        let (rows_spec, entries_spec, cols_spec) = (rows_spec?, entries_spec?, cols_spec?);

        for (label, spec) in [("rows", &rows_spec), ("entries", &entries_spec)] {
            if spec.name != "IndexedRVDSpec2" {
                return Err(HailError::InvalidFormat(format!(
                    "MatrixTable {label} component is {}, expected IndexedRVDSpec2",
                    spec.name
                )));
            }
        }
        let index_spec = rows_spec
            .index_spec
            .clone()
            .ok_or_else(|| HailError::Index("MatrixTable rows are not indexed".to_string()))?;
        let entries_index = entries_spec
            .index_spec
            .as_ref()
            .ok_or_else(|| HailError::Index("MatrixTable entries are not indexed".to_string()))?;
        let offset_field = entries_index.offset_field.clone().ok_or_else(|| {
            HailError::Index(
                "MatrixTable entries index spec has no _offsetField; cannot locate entries"
                    .to_string(),
            )
        })?;
        let rows_index_dir = resolve_rel_path(&rows_dir, &index_spec.rel_path)?;
        let entries_index_dir = resolve_rel_path(&entries_dir, &entries_index.rel_path)?;
        if rows_index_dir != entries_index_dir {
            return Err(HailError::Index(format!(
                "MatrixTable rows and entries use different indexes ({rows_index_dir} vs {entries_index_dir})"
            )));
        }
        if rows_spec.part_files != entries_spec.part_files {
            return Err(HailError::InvalidFormat(
                "MatrixTable rows and entries have different part files".to_string(),
            ));
        }
        if index_spec.leaf_codec.buffer_spec.uses_lz4hc() {
            return Err(HailError::Codec(
                "MatrixTable point reads via historical LZ4HC index offsets are not qualified"
                    .to_string(),
            ));
        }
        for (label, spec) in [
            ("rows", &rows_spec),
            ("entries", &entries_spec),
            ("cols", &cols_spec),
        ] {
            if let Some(codec) = spec.codec_spec.buffer_spec.unsupported_decode_codec() {
                return Err(HailError::Codec(format!(
                    "MatrixTable {label} use unsupported codec {codec}"
                )));
            }
        }

        let entries_record_type = ETypeParser::parse(&entries_spec.codec_spec.e_type)?;
        let (entries_field, entry_type) = match &entries_record_type {
            EncodedType::EBaseStruct { fields, .. } if fields.len() == 1 => {
                match &fields[0].encoded_type {
                    EncodedType::EArray { element, .. } => {
                        (fields[0].name.clone(), element.as_ref().clone())
                    }
                    _ => {
                        return Err(HailError::InvalidFormat(
                            "MatrixTable entries record field is not an array".to_string(),
                        ))
                    }
                }
            }
            _ => {
                return Err(HailError::InvalidFormat(
                    "MatrixTable entries record must be a struct with one array field".to_string(),
                ))
            }
        };

        let partitioner = LocusPartitioner::from_bounds(&rows_spec.range_bounds)?;
        if partitioner.n_partitions() != rows_spec.part_files.len() {
            return Err(HailError::InvalidFormat(format!(
                "MatrixTable has {} range bounds for {} part files",
                partitioner.n_partitions(),
                rows_spec.part_files.len()
            )));
        }
        let partition_counts = metadata
            .partition_counts()
            .filter(|counts| counts.len() == rows_spec.part_files.len());

        let index_cache = moka::sync::Cache::builder()
            .max_capacity(index_cache_bytes)
            .weigher(|_k: &usize, reader: &Arc<IndexReader>| {
                reader.estimated_size_bytes().min(u32::MAX as usize) as u32
            })
            .build();

        debug!(
            partitions = rows_spec.part_files.len(),
            contigs = partitioner.contig_names.len(),
            "MatrixTable opened"
        );

        Ok(Self {
            block_allowance: compressed_block_allowance(&entries_spec.codec_spec.buffer_spec),
            rows: ComponentHandle {
                dir: rows_dir,
                buffer_spec: rows_spec.codec_spec.buffer_spec.clone(),
                record_type: ETypeParser::parse(&rows_spec.codec_spec.e_type)?,
            },
            entries: ComponentHandle {
                dir: entries_dir,
                buffer_spec: entries_spec.codec_spec.buffer_spec.clone(),
                record_type: entries_record_type,
            },
            cols_component: ComponentHandle {
                dir: cols_dir,
                buffer_spec: cols_spec.codec_spec.buffer_spec.clone(),
                record_type: ETypeParser::parse(&cols_spec.codec_spec.e_type)?,
            },
            cols_part_files: cols_spec.part_files.clone(),
            row_key: rows_spec.key.clone(),
            entries_field,
            entry_type,
            offset_field,
            index_spec,
            index_dir: rows_index_dir,
            part_files: rows_spec.part_files.into(),
            partitioner,
            partition_counts,
            cols: OnceCell::new(),
            index_cache,
            index_loads: AtomicUsize::new(0),
            metadata_cache,
            cache_opts,
            mt_path,
            metadata,
        })
    }

    pub fn path(&self) -> &str {
        &self.mt_path
    }

    pub fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    pub fn row_key_fields(&self) -> &[String] {
        &self.row_key
    }

    /// Element type of the entries array (one struct per column).
    pub fn entry_type(&self) -> &EncodedType {
        &self.entry_type
    }

    /// Encoded type of the column struct.
    pub fn col_type(&self) -> &EncodedType {
        &self.cols_component.record_type
    }

    pub fn n_partitions(&self) -> usize {
        self.part_files.len()
    }

    /// Number of columns (reads the cols component on first use).
    pub fn n_cols(&self) -> Result<usize> {
        Ok(self.cols()?.len())
    }

    /// Number of per-partition index readers loaded so far (diagnostic).
    pub fn index_reader_loads(&self) -> usize {
        self.index_loads.load(AtomicOrdering::Relaxed)
    }

    /// Column structs in column order. Read once, then cached.
    pub fn cols(&self) -> Result<Arc<Vec<EncodedValue>>> {
        self.cols
            .get_or_try_init(|| {
                let parts = join_path(&self.cols_component.dir, "parts");
                let mut cols = Vec::new();
                for part in &self.cols_part_files {
                    let bytes = read_whole(&join_path(&parts, part))?;
                    let mut buffer =
                        crate::buffer::BufferBuilder::from_reader(std::io::Cursor::new(bytes))
                            .build_from_spec(&self.cols_component.buffer_spec)?;
                    while buffer.read_bool()? {
                        cols.push(
                            self.cols_component
                                .record_type
                                .read_present_value(&mut buffer)?,
                        );
                    }
                }
                Ok(Arc::new(cols))
            })
            .cloned()
    }

    /// Build a row key in index field order: `{locus: {contig, position}, alleles}`.
    pub fn variant_key(contig: &str, position: i32, alleles: &[&str]) -> EncodedValue {
        EncodedValue::Struct(vec![
            (
                "locus".to_string(),
                EncodedValue::Struct(vec![
                    (
                        "contig".to_string(),
                        EncodedValue::Binary(contig.as_bytes().to_vec()),
                    ),
                    ("position".to_string(), EncodedValue::Int32(position)),
                ]),
            ),
            (
                "alleles".to_string(),
                EncodedValue::Array(
                    alleles
                        .iter()
                        .map(|a| EncodedValue::Binary(a.as_bytes().to_vec()))
                        .collect(),
                ),
            ),
        ])
    }

    /// Candidate partitions for a key: bound containment, minus partitions
    /// known to be empty.
    fn candidate_partitions(&self, key: &EncodedValue) -> Result<Vec<usize>> {
        let (contig, position, alleles) = key_parts(key)?;
        let mut candidates = self.partitioner.find(&contig, position, Some(&alleles));
        if let Some(counts) = &self.partition_counts {
            candidates.retain(|&p| counts[p] > 0);
        }
        Ok(candidates)
    }

    /// Partitions that may hold `key` (bounds contain it and the partition
    /// is not known to be empty). Pure metadata, no I/O.
    pub fn partitions_for_key(&self, key: &EncodedValue) -> Result<Vec<usize>> {
        self.candidate_partitions(key)
    }

    /// Row keys stored in one partition, in order (loads that partition's
    /// index through the cache). Diagnostic / sampling helper.
    pub fn partition_keys(&self, partition: usize) -> Result<Vec<EncodedValue>> {
        if partition >= self.part_files.len() {
            return Err(HailError::InvalidFormat(format!(
                "partition {partition} out of range ({} partitions)",
                self.part_files.len()
            )));
        }
        Ok(self
            .index_reader(partition)?
            .leaf_entries()
            .into_iter()
            .map(|entry| entry.key.clone())
            .collect())
    }

    fn index_reader(&self, partition: usize) -> Result<Arc<IndexReader>> {
        self.index_cache
            .try_get_with(partition, || {
                self.load_index_reader(partition).map(Arc::new)
            })
            .map_err(|error: Arc<HailError>| {
                HailError::Index(format!(
                    "failed to load index for partition {partition} of {}: {error}",
                    self.mt_path
                ))
            })
    }

    fn load_index_reader(&self, partition: usize) -> Result<IndexReader> {
        self.index_loads.fetch_add(1, AtomicOrdering::Relaxed);
        let index_dir = join_path(
            &self.index_dir,
            &format!("{}.idx", self.part_files[partition]),
        );
        let fetch = |file: &str| -> Result<Vec<u8>> {
            let path = join_path(&index_dir, file);
            match (&self.metadata_cache, &self.cache_opts) {
                (Some(cache), Some(opts)) if opts.enabled && is_cloud_path(&path) => {
                    cache.get_or_fetch(&index_dir, file, opts, || read_whole(&path))
                }
                _ => read_whole(&path),
            }
        };
        // Hail always names the index data file `index`; fetch it alongside
        // the metadata and re-fetch only if the metadata says otherwise.
        let (meta_bytes, index_bytes) = std::thread::scope(|scope| {
            let index = scope.spawn(|| fetch("index"));
            let meta = fetch("metadata.json.gz");
            let index = index.join().unwrap_or_else(|_| {
                Err(HailError::Index("index loader thread panicked".to_string()))
            });
            (meta, index)
        });
        let meta_bytes = meta_bytes?;
        let index_meta: crate::index::IndexMetadata =
            parse_metadata_at(&meta_bytes, &join_path(&index_dir, "metadata.json.gz"))?;
        let index_bytes = if index_meta.index_path == "index" {
            index_bytes?
        } else {
            fetch(&index_meta.index_path)?
        };
        IndexReader::from_bytes(&index_dir, &self.index_spec, &meta_bytes, index_bytes)
    }

    /// Fetch and decode one record from `component`'s partition file.
    fn read_record(
        &self,
        component: &ComponentHandle,
        partition: usize,
        record_vo: i64,
        next_vo: Option<i64>,
    ) -> Result<EncodedValue> {
        let part_path = join_path(
            &join_path(&component.dir, "parts"),
            &self.part_files[partition],
        );
        fetch_and_decode_record(
            |start, end| range_read_exact_or_tail(&part_path, start, end, None),
            &part_path,
            record_vo,
            next_vo,
            self.block_allowance,
            &component.buffer_spec,
            &component.record_type,
        )
    }

    fn unwrap_entries(&self, record: EncodedValue) -> Result<Vec<EncodedValue>> {
        match record {
            EncodedValue::Struct(mut fields) => {
                let position = fields
                    .iter()
                    .position(|(name, _)| name == &self.entries_field)
                    .ok_or_else(|| {
                        HailError::InvalidFormat("entries record lacks entries array".to_string())
                    })?;
                match fields.swap_remove(position).1 {
                    EncodedValue::Array(entries) => Ok(entries),
                    EncodedValue::Null => Ok(Vec::new()),
                    _ => Err(HailError::InvalidFormat(
                        "entries field is not an array".to_string(),
                    )),
                }
            }
            _ => Err(HailError::InvalidFormat(
                "entries record is not a struct".to_string(),
            )),
        }
    }

    /// Entries array for one row key, or `None` if the variant is absent.
    pub fn lookup_entries(&self, key: &EncodedValue) -> Result<Option<Vec<EncodedValue>>> {
        Ok(self.lookup_row(key, false)?.map(|hit| hit.entries))
    }

    /// Look up one row: entries always, row fields (e.g. VEP) only when
    /// `with_row_fields` is set, since they cost a second sized read.
    pub fn lookup_row(
        &self,
        key: &EncodedValue,
        with_row_fields: bool,
    ) -> Result<Option<MtRowHit>> {
        for partition in self.candidate_partitions(key)? {
            let reader = self.index_reader(partition)?;
            let Some(hit) = reader.lookup_entry(key)? else {
                continue;
            };
            let entries_vo = annotation_offset(&hit.entry.annotation, &self.offset_field)
                .ok_or_else(|| {
                    HailError::Index(format!(
                        "index entry has no {} annotation in partition {partition}",
                        self.offset_field
                    ))
                })?;
            let next_entries_vo = hit
                .next
                .as_ref()
                .and_then(|next| annotation_offset(&next.annotation, &self.offset_field));
            let record = self.read_record(&self.entries, partition, entries_vo, next_entries_vo)?;
            let entries = self.unwrap_entries(record)?;
            let row = if with_row_fields {
                let next_row_vo = hit.next.as_ref().map(|next| next.offset);
                Some(self.read_record(&self.rows, partition, hit.entry.offset, next_row_vo)?)
            } else {
                None
            };
            return Ok(Some(MtRowHit { row, entries }));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows of `tests/fixtures/tiny-phewas.mt`, mirroring the generator.
    pub(crate) const FIXTURE_ROWS: [(&str, i32, [&str; 2], &str); 8] = [
        ("chr1", 100, ["A", "C"], "rs100"),
        ("chr1", 200, ["G", "T"], "rs200"),
        ("chr1", 300, ["C", "A"], "rs300a"),
        ("chr1", 300, ["C", "G"], "rs300b"),
        ("chr1", 400, ["T", "C"], "rs400"),
        ("chr2", 50, ["A", "G"], "rs2_50"),
        ("chr2", 150, ["C", "T"], "rs2_150"),
        ("chr2", 250, ["G", "A"], "rs2_250"),
    ];
    const MISSING_ENTRIES: [(usize, usize); 4] = [(1, 2), (5, 0), (5, 3), (7, 1)];
    const MISSING_PVALUE: (usize, usize) = (2, 1);

    fn field<'a>(value: &'a EncodedValue, name: &str) -> Option<&'a EncodedValue> {
        match value {
            EncodedValue::Struct(fields) => fields.iter().find(|(n, _)| n == name).map(|(_, v)| v),
            _ => None,
        }
    }

    fn field_str(value: &EncodedValue, name: &str) -> Option<String> {
        field(value, name).and_then(EncodedValue::as_string)
    }

    fn assert_entry_matches(r: usize, c: usize, entry: &EncodedValue) {
        if MISSING_ENTRIES.contains(&(r, c)) {
            assert_eq!(
                entry,
                &EncodedValue::Null,
                "entry ({r},{c}) should be missing"
            );
            return;
        }
        let p = 10f64.powf(-(1.0 + r as f64 + 0.25 * c as f64));
        match field(entry, "Pvalue") {
            Some(EncodedValue::Float64(v)) => {
                assert!((v - p.ln()).abs() < 1e-9, "({r},{c}) Pvalue {v} != ln {p}")
            }
            Some(EncodedValue::Null) => assert_eq!((r, c), MISSING_PVALUE),
            other => panic!("({r},{c}) unexpected Pvalue {other:?}"),
        }
        assert_eq!(
            field(entry, "N"),
            Some(&EncodedValue::Int32(1000 + 10 * r as i32 + c as i32))
        );
        let sign = if c.is_multiple_of(2) { 1.0 } else { -1.0 };
        match field(entry, "BETA") {
            Some(EncodedValue::Float64(b)) => {
                assert!((b - 0.01 * (r as f64 + 1.0) * sign).abs() < 1e-12)
            }
            other => panic!("({r},{c}) unexpected BETA {other:?}"),
        }
    }

    const FIXTURE: &str = "tests/fixtures/tiny-phewas.mt";

    fn bound(c0: &str, p0: i64, c1: &str, p1: i64) -> Interval {
        Interval {
            start: serde_json::json!({"locus": {"contig": c0, "position": p0}}),
            end: serde_json::json!({"locus": {"contig": c1, "position": p1}}),
            include_start: true,
            include_end: false,
        }
    }

    #[test]
    fn partitioner_handles_cross_contig_and_gaps() {
        let bounds = vec![
            bound("chr1", 1, "chr1", 1000),
            bound("chr1", 1000, "chr2", 500), // spans chr1 -> chr2
            bound("chr2", 500, "chr2", 900),
            bound("chr2", 900, "chrY", 10), // spans chr2 -> chrY (chrX inside)
            bound("chrY", 10, "chr1_KI270706v1_random", 5),
            bound("chr1_KI270706v1_random", 5, "HLA-A*01", 3),
        ];
        let p = LocusPartitioner::from_bounds(&bounds).unwrap();
        assert_eq!(p.find("chr1", 1, None), vec![0]);
        assert_eq!(p.find("chr1", 999, None), vec![0]);
        assert_eq!(p.find("chr1", 1000, None), vec![1]);
        assert_eq!(p.find("chr1", 248_000_000, None), vec![1]);
        assert_eq!(p.find("chr2", 1, None), vec![1]);
        assert_eq!(p.find("chr2", 500, None), vec![2]);
        assert_eq!(p.find("chr2", 1_000_000, None), vec![3]);
        // chrX never appears in a bound: placed inside the chr2 -> chrY span.
        assert_eq!(p.find("chrX", 12345, None), vec![3]);
        assert_eq!(p.find("chrY", 9, None), vec![3]);
        assert_eq!(p.find("chrY", 10, None), vec![4]);
        // Alt contig ordering comes from bound order, not lexicographic order.
        assert_eq!(p.find("chr1_KI270706v1_random", 1, None), vec![4]);
        assert_eq!(p.find("chr1_KI270706v1_random", 9, None), vec![5]);
        // Before the first bound / after the last / unknown non-standard contig.
        assert!(p.find("chr1", 0, None).is_empty());
        assert!(p.find("HLA-A*01", 3, None).is_empty());
        assert!(p.find("chrUn_unknown", 1, None).is_empty());
    }

    #[test]
    fn partitioner_with_allele_bounds_and_inclusive_ends() {
        let mut b = Vec::new();
        let point = |c: &str, p: i64, a: &[&str]| serde_json::json!({"locus": {"contig": c, "position": p}, "alleles": a});
        b.push(Interval {
            start: point("chr1", 1, &["A", "C"]),
            end: point("chr1", 100, &["A", "C"]),
            include_start: true,
            include_end: true,
        });
        b.push(Interval {
            start: point("chr1", 100, &["A", "G"]),
            end: point("chr1", 200, &["T", "C"]),
            include_start: true,
            include_end: true,
        });
        let p = LocusPartitioner::from_bounds(&b).unwrap();
        let a = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(p.find("chr1", 100, Some(&a(&["A", "C"]))), vec![0]);
        assert_eq!(p.find("chr1", 100, Some(&a(&["A", "G"]))), vec![1]);
        // Between the two bounds (A,CC sorts after A,C and before A,G).
        assert!(p.find("chr1", 100, Some(&a(&["A", "CC"]))).is_empty());
    }

    #[test]
    fn partitioner_unbounded_endpoints() {
        let b = vec![Interval {
            start: serde_json::json!({}),
            end: serde_json::json!({}),
            include_start: true,
            include_end: true,
        }];
        let p = LocusPartitioner::from_bounds(&b).unwrap();
        // Unknown contig with no ranked contigs at all: not placeable.
        assert!(p.find("chr1", 5, None).is_empty());
    }

    type FetchLog = std::rc::Rc<std::cell::RefCell<Vec<(u64, Option<u64>)>>>;

    /// Fetch closure over an in-memory object store that records each range.
    fn recording_fetch(
        data: Vec<u8>,
    ) -> (
        impl FnMut(u64, Option<u64>) -> Result<bytes::Bytes>,
        FetchLog,
    ) {
        use object_store::{memory::InMemory, path::Path as ObjPath, ObjectStore};
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let obj = ObjPath::from("part");
        crate::io::adapter::IO_RUNTIME
            .block_on(store.put(&obj, bytes::Bytes::from(data).into()))
            .unwrap();
        let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let log = calls.clone();
        let fetch = move |start: u64, end: Option<u64>| {
            log.borrow_mut().push((start, end));
            crate::io::adapter::IO_RUNTIME.block_on(crate::io::adapter::get_tail_range_retrying(
                &store,
                &obj,
                "gs://test/part",
                None,
                start,
                end,
            ))
        };
        (fetch, calls)
    }

    fn zstd_spec() -> BufferSpec {
        BufferSpec::LEB128 {
            child: Box::new(BufferSpec::Blocking {
                block_size: 65_536,
                child: Box::new(BufferSpec::ZstdBlock {
                    block_size: 65_536,
                    child: Box::new(BufferSpec::StreamBlock),
                }),
            }),
        }
    }

    /// A StreamBlock-framed zstd block holding `payload`.
    fn framed_block(payload: &[u8]) -> Vec<u8> {
        let compressed = zstd::encode_all(payload, 3).unwrap();
        let mut block = Vec::new();
        block.extend_from_slice(&((4 + compressed.len()) as u32).to_le_bytes());
        block.extend_from_slice(&(payload.len() as i32).to_le_bytes());
        block.extend_from_slice(&compressed);
        block
    }

    #[test]
    fn non_eof_decode_error_does_not_retry() {
        // A block whose compressed payload is garbage: a codec error, not EOF.
        let mut data = vec![];
        data.extend_from_slice(&12u32.to_le_bytes());
        data.extend_from_slice(&100i32.to_le_bytes());
        data.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef, 0, 0, 0, 0]);
        data.extend(std::iter::repeat_n(0u8, 4096));
        let (fetch, calls) = recording_fetch(data);
        let error = fetch_and_decode_record(
            fetch,
            "test",
            0,
            Some(1000 << 16),
            70_000,
            &zstd_spec(),
            &EncodedType::EInt64 { required: true },
        )
        .unwrap_err();
        assert!(!is_short_read_error(&error), "{error}");
        assert_eq!(*calls.borrow(), vec![(0, Some(1000))]);
    }

    #[test]
    fn short_bounded_read_retries_once_with_bounded_window() {
        // Record (present byte + Int64) split across two blocks; the (wrong)
        // successor bound points at the start of the second block, so the
        // first window holds only the first block.
        let first = framed_block(&[1u8]); // presence byte only
        let second = framed_block(&42i64.to_le_bytes());
        let first_len = first.len() as u64;
        let mut data = first;
        data.extend_from_slice(&second);
        data.extend(std::iter::repeat_n(0u8, 64)); // more file after
        let (fetch, calls) = recording_fetch(data);
        let value = fetch_and_decode_record(
            fetch,
            "test",
            0,
            Some((first_len << 16) as i64),
            70_000,
            &zstd_spec(),
            &EncodedType::EInt64 { required: true },
        )
        .unwrap();
        assert_eq!(value, EncodedValue::Int64(42));
        assert_eq!(
            *calls.borrow(),
            vec![
                (0, Some(first_len)),
                (0, Some(first_len + SHORT_READ_RETRY_EXTRA))
            ]
        );
    }

    #[test]
    fn short_read_at_end_of_file_does_not_retry() {
        // The window was not filled (object ended): retrying cannot help.
        let data = framed_block(&[1u8]);
        let len = data.len() as u64;
        let (fetch, calls) = recording_fetch(data);
        let error = fetch_and_decode_record(
            fetch,
            "test",
            0,
            Some((5 << 16) | 3),
            70_000,
            &zstd_spec(),
            &EncodedType::EInt64 { required: true },
        )
        .unwrap_err();
        assert!(is_short_read_error(&error), "{error}");
        assert_eq!(calls.borrow().len(), 1);
        assert!(calls.borrow()[0].1.unwrap() > len);
    }

    #[test]
    fn record_byte_range_bounds() {
        let allowance = 70_000;
        // Next record starts on a block boundary: read exactly up to it.
        assert_eq!(
            record_byte_range((100 << 16) | 5, Some(300 << 16), allowance),
            (100, Some(300))
        );
        // Next record starts inside a block: include that whole block.
        assert_eq!(
            record_byte_range((100 << 16) | 5, Some((300 << 16) | 7), allowance),
            (100, Some(300 + allowance))
        );
        // Same block as the current record.
        assert_eq!(
            record_byte_range((100 << 16) | 5, Some((100 << 16) | 900), allowance),
            (100, Some(100 + allowance))
        );
        // Last record: to EOF.
        assert_eq!(record_byte_range(100 << 16, None, allowance), (100, None));
    }

    fn open_fixture() -> MatrixTableSource {
        MatrixTableSource::open(FIXTURE, None).unwrap()
    }

    fn key(contig: &str, pos: i32, r: &str, a: &str) -> EncodedValue {
        MatrixTableSource::variant_key(contig, pos, &[r, a])
    }

    #[test]
    fn fixture_opens_with_shared_index_and_offset_field() {
        let mt = open_fixture();
        assert_eq!(mt.n_partitions(), 4);
        assert_eq!(mt.row_key_fields(), ["locus", "alleles"]);
        assert_eq!(mt.offset_field, "entries_offset");
        assert!(mt.index_dir.ends_with("index"));
        assert_eq!(mt.n_cols().unwrap(), 4);
        assert_eq!(mt.partition_counts, Some(vec![2, 4, 0, 2]));
        let EncodedType::EBaseStruct { fields, .. } = mt.entry_type() else {
            panic!("entry type is a struct");
        };
        assert!(fields.iter().any(|f| f.name == "Pvalue"));
    }

    #[test]
    fn fixture_lookup_first_and_last_key_of_each_partition() {
        let mt = open_fixture();
        for (row, (contig, pos, alleles, rsid)) in FIXTURE_ROWS.iter().enumerate() {
            let hit = mt
                .lookup_row(&key(contig, *pos, alleles[0], alleles[1]), true)
                .unwrap()
                .unwrap_or_else(|| panic!("row {row} missing"));
            assert_eq!(hit.entries.len(), 4);
            let row_value = hit.row.unwrap();
            assert_eq!(field_str(&row_value, "rsid"), Some(rsid.to_string()));
            for (col, entry) in hit.entries.iter().enumerate() {
                assert_entry_matches(row, col, entry);
            }
        }
    }

    #[test]
    fn fixture_lookup_misses() {
        let mt = open_fixture();
        // Same locus, wrong alleles.
        assert!(mt
            .lookup_entries(&key("chr1", 300, "C", "T"))
            .unwrap()
            .is_none());
        // Inside a non-empty partition but absent.
        assert!(mt
            .lookup_entries(&key("chr1", 150, "A", "C"))
            .unwrap()
            .is_none());
        // Before the first bound / unknown contig.
        assert!(mt
            .lookup_entries(&key("chr1", 0, "A", "C"))
            .unwrap()
            .is_none());
        assert!(mt
            .lookup_entries(&key("chr7", 10, "A", "C"))
            .unwrap()
            .is_none());
    }

    #[test]
    fn fixture_variant_in_contig_spanning_partition() {
        let mt = open_fixture();
        assert_eq!(mt.partitioner.find("chr2", 50, None), vec![1]);
        assert_eq!(mt.partitioner.find("chr1", 400, None), vec![1]);
        let entries = mt
            .lookup_entries(&key("chr2", 50, "A", "G"))
            .unwrap()
            .unwrap();
        assert_entry_matches(5, 1, &entries[1]);
    }

    #[test]
    fn fixture_empty_partition_returns_none_without_index_read() {
        let mt = open_fixture();
        assert_eq!(mt.partitioner.find("chr2", 110, None), vec![2]);
        assert!(mt
            .lookup_entries(&key("chr2", 110, "A", "G"))
            .unwrap()
            .is_none());
        assert_eq!(mt.index_reader_loads(), 0);
        // A normal lookup loads exactly one index, and reuses it.
        mt.lookup_entries(&key("chr2", 150, "C", "T"))
            .unwrap()
            .unwrap();
        mt.lookup_entries(&key("chr2", 250, "G", "A"))
            .unwrap()
            .unwrap();
        assert_eq!(mt.index_reader_loads(), 1);
    }

    #[test]
    fn fixture_partition_keys_in_order() {
        let mt = open_fixture();
        let keys = mt.partition_keys(1).unwrap();
        let expected: Vec<_> = FIXTURE_ROWS[2..6]
            .iter()
            .map(|(c, p, a, _)| key(c, *p, a[0], a[1]))
            .collect();
        assert_eq!(keys, expected);
        assert_eq!(mt.partitions_for_key(&expected[3]).unwrap(), vec![1]);
        assert!(mt.partition_keys(2).unwrap().is_empty());
        assert!(mt.partition_keys(9).is_err());
    }

    #[test]
    fn fixture_cols_are_in_column_order() {
        let mt = open_fixture();
        let cols = mt.cols().unwrap();
        let names: Vec<_> = cols
            .iter()
            .map(|c| field_str(c, "phenoname").unwrap())
            .collect();
        assert_eq!(names, ["pheno_a", "pheno_b", "pheno_c", "pheno_d"]);
    }

    /// The sized-read path (single ranged GET through an object store) yields
    /// the same record as decoding the whole partition file from disk.
    #[test]
    fn in_memory_object_store_sized_read_matches_full_reader() {
        use object_store::{memory::InMemory, path::Path as ObjPath, ObjectStore};
        let mt = open_fixture();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for (row, (contig, pos, alleles, _)) in FIXTURE_ROWS.iter().enumerate() {
            let key = key(contig, *pos, alleles[0], alleles[1]);
            let partition = mt.candidate_partitions(&key).unwrap()[0];
            let reader = mt.index_reader(partition).unwrap();
            let hit = reader.lookup_entry(&key).unwrap().unwrap();
            let vo = annotation_offset(&hit.entry.annotation, "entries_offset").unwrap();
            let next = hit
                .next
                .as_ref()
                .and_then(|n| annotation_offset(&n.annotation, "entries_offset"));
            let part_path = format!("{}/parts/{}", mt.entries.dir, mt.part_files[partition]);
            let data = std::fs::read(&part_path).unwrap();
            let obj = ObjPath::from(format!("p{partition}"));
            crate::io::adapter::IO_RUNTIME
                .block_on(store.put(&obj, bytes::Bytes::from(data.clone()).into()))
                .unwrap();
            let (start, end) = record_byte_range(vo, next, mt.block_allowance);
            let bytes = crate::io::adapter::IO_RUNTIME
                .block_on(crate::io::adapter::get_tail_range_retrying(
                    &store,
                    &obj,
                    "gs://test/p",
                    None,
                    start,
                    end,
                ))
                .unwrap();
            let local = (vo as u64 & 0xFFFF) as usize;
            let sized = decode_record_at(
                std::io::Cursor::new(bytes),
                local,
                &mt.entries.buffer_spec,
                &mt.entries.record_type,
            )
            .unwrap();
            // Full reader: whole file from offset 0, seek to the block.
            let full = decode_record_at(
                std::io::Cursor::new(data[start as usize..].to_vec()),
                local,
                &mt.entries.buffer_spec,
                &mt.entries.record_type,
            )
            .unwrap();
            assert_eq!(sized, full, "row {row}");
            assert_eq!(
                mt.unwrap_entries(sized).unwrap(),
                mt.lookup_entries(&key).unwrap().unwrap()
            );
        }
    }
}
