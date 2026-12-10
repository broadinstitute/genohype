//! Hail Table Data Source Adapter
//!
//! Implements the `DataSource` trait for native Hail Tables (.ht directories).

use crate::buffer::{BlockMap, BufferBuilder, InputBuffer};
use crate::codec::{ETypeParser, EncodedType, EncodedValue};
use crate::datasource::DataSource;
use crate::index::IndexReader;
use crate::io::{join_path, resolve_rel_path};
use crate::metadata::{BufferSpec, CacheOptions, MetadataCache, RVDComponentSpec, TableMetadata};
use crate::projection::ProjectionTree;
use crate::query::{
    filter_partitions, filter_partitions_with_intervals, IntervalList, KeyRange, KeyValue,
    PartitionStream,
};
use crate::schema::PairedSchema;
use crate::HailError;
use crate::Result;
use crossbeam_channel;
use rayon::prelude::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tracing::{debug, info, info_span, instrument, warn};

/// Iterator that processes partitions sequentially in sorted order.
/// This ensures rows are yielded in key order for merge-join operations.
pub struct SortedPartitionIterator {
    partition_indices: Vec<usize>,
    current_partition: usize,
    current_stream: Option<PartitionStream>,
    rows_path: String,
    part_files: Vec<String>,
    row_type: EncodedType,
    buffer_spec: BufferSpec,
    ranges: Vec<KeyRange>,
    intervals: Option<Arc<IntervalList>>,
    decode_projection: Option<Arc<ProjectionTree>>,
    snapshot: Option<crate::io::SourceSnapshot>,
}

impl SortedPartitionIterator {
    pub fn new(
        partition_indices: Vec<usize>,
        rows_path: String,
        part_files: Vec<String>,
        row_type: EncodedType,
        buffer_spec: BufferSpec,
        ranges: Vec<KeyRange>,
        snapshot: Option<crate::io::SourceSnapshot>,
    ) -> Self {
        Self::new_with_projection(
            partition_indices,
            rows_path,
            part_files,
            row_type,
            buffer_spec,
            ranges,
            None,
            None,
            snapshot,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_projection(
        partition_indices: Vec<usize>,
        rows_path: String,
        part_files: Vec<String>,
        row_type: EncodedType,
        buffer_spec: BufferSpec,
        ranges: Vec<KeyRange>,
        intervals: Option<Arc<IntervalList>>,
        decode_projection: Option<Arc<ProjectionTree>>,
        snapshot: Option<crate::io::SourceSnapshot>,
    ) -> Self {
        Self {
            partition_indices,
            current_partition: 0,
            current_stream: None,
            rows_path,
            part_files,
            row_type,
            buffer_spec,
            ranges,
            intervals,
            decode_projection,
            snapshot,
        }
    }

    fn open_partition(&mut self, idx: usize) -> Result<PartitionStream> {
        let part_file = &self.part_files[idx];
        let parts_path = join_path(&self.rows_path, "parts");
        let part_path = join_path(&parts_path, part_file);

        let reader = crate::io::get_reader_with_snapshot(&part_path, self.snapshot.as_ref())?;
        let buffer = BufferBuilder::from_reader(reader).build_from_spec(&self.buffer_spec)?;
        Ok(PartitionStream::with_intervals(
            buffer,
            self.row_type.clone(),
            self.ranges.clone(),
            self.intervals.clone(),
            0,
        )
        .with_decode_projection(self.decode_projection.clone()))
    }
}

impl Iterator for SortedPartitionIterator {
    type Item = Result<EncodedValue>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // Try to get next row from current stream
            if let Some(ref mut stream) = self.current_stream {
                if let Some(row) = stream.next() {
                    return Some(row);
                }
                // Current stream exhausted, move to next partition
                self.current_stream = None;
            }

            // Check if we have more partitions
            if self.current_partition >= self.partition_indices.len() {
                return None;
            }

            // Open next partition
            let idx = self.partition_indices[self.current_partition];
            self.current_partition += 1;

            match self.open_partition(idx) {
                Ok(stream) => {
                    debug!("Opened partition {} for sorted iteration", idx);
                    self.current_stream = Some(stream);
                }
                Err(e) => {
                    warn!("Failed to open partition {}: {}", idx, e);
                    return Some(Err(e));
                }
            }
        }
    }
}

/// Decode one record from a partition stream positioned at the start of the
/// compressed block that contains it.
///
/// `local_offset` is the low 16 bits of the record's Hail virtual offset (the
/// byte position inside the decompressed block). Records are framed by a
/// presence byte; a zero byte (end of partition) decodes as `Null`.
pub fn decode_record_at<R: std::io::Read + Send + 'static>(
    reader: R,
    local_offset: usize,
    buffer_spec: &BufferSpec,
    record_type: &EncodedType,
) -> Result<EncodedValue> {
    let mut buffer = BufferBuilder::from_reader(reader).build_from_spec(buffer_spec)?;
    if local_offset > 0 {
        let mut skipped = vec![0u8; local_offset];
        buffer.read_exact(&mut skipped)?;
    }
    if !buffer.read_bool()? {
        return Ok(EncodedValue::Null);
    }
    record_type.read_present_value(&mut buffer)
}

/// DataSource implementation for Hail Tables
///
/// Provides read access to Hail Table format (.ht directories) using:
/// - Partition pruning based on key ranges
/// - B-tree index lookups for efficient point queries
/// - Row decoding from partition files
///
/// Supports both local and cloud storage paths (GCS, S3).
#[derive(Clone)]
pub struct HailTableSource {
    /// Path to the rows directory
    rows_path: String,
    /// Base path to the table
    table_path: String,
    /// RVD metadata for rows
    rvd_spec: RVDComponentSpec,
    /// Parsed row type for decoding
    row_type: EncodedType,
    /// Strictly paired physical and logical row schema.
    row_schema: PairedSchema,
    /// Cached index readers (one per partition) - Arc/Mutex for thread safety
    index_readers: Arc<Mutex<HashMap<usize, Arc<IndexReader>>>>,
    /// Cached block maps for efficient random access (one per partition) - Arc/Mutex for thread safety
    block_maps: Arc<Mutex<HashMap<usize, Arc<BlockMap>>>>,
    /// Per-partition row counts from top-level metadata (avoids fetching index files)
    partition_counts: Option<Vec<usize>>,
    /// Top-level table metadata (version info, references path)
    table_metadata: Option<TableMetadata>,
    /// Metadata cache for index file caching
    metadata_cache: Option<Arc<MetadataCache>>,
    /// Cache options
    cache_opts: Option<CacheOptions>,
    /// Explicit immutable source context. Never process-global.
    source_snapshot: Option<crate::io::SourceSnapshot>,
}

impl HailTableSource {
    /// Open a Hail table
    ///
    /// # Arguments
    /// * `table_path` - Path to the table directory (local or cloud URL)
    pub fn new(table_path: &str) -> Result<Self> {
        Self::open(table_path, None)
    }

    /// Open a Hail table with optional metadata caching.
    ///
    /// When `cache_opts` is provided, metadata files are cached on the local
    /// filesystem to avoid re-downloading on every CLI invocation.
    pub fn open(table_path: &str, cache_opts: Option<CacheOptions>) -> Result<Self> {
        Self::open_with_snapshot(table_path, cache_opts, None)
    }

    pub fn open_with_snapshot(
        table_path: &str,
        cache_opts: Option<CacheOptions>,
        source_snapshot: Option<crate::io::SourceSnapshot>,
    ) -> Result<Self> {
        let _span = info_span!(
            "HailTableSource::open",
            table_path,
            snapshot = source_snapshot.is_some()
        )
        .entered();

        let table_path = table_path.trim_end_matches('/').to_string();
        let rows_path = join_path(&table_path, "rows");

        // Set up cache if options provided
        let cache = if source_snapshot.is_some() {
            None
        } else {
            cache_opts.as_ref().and_then(|_| MetadataCache::new())
        };

        // Load RVD metadata
        let metadata_path = join_path(&rows_path, "metadata.json.gz");
        debug!("Loading RVD metadata from {}", metadata_path);
        let rvd_spec = RVDComponentSpec::from_path_cached_with_snapshot(
            &metadata_path,
            &table_path,
            cache.as_ref(),
            cache_opts.as_ref(),
            source_snapshot.as_ref(),
        )?;
        debug!(
            "RVD metadata loaded: {} partitions, {} range bounds",
            rvd_spec.part_files.len(),
            rvd_spec.range_bounds.len()
        );

        // Parse and recursively validate both physical and logical row types.
        // Opening a Hail table fails closed before any export can guess how an
        // EBinary should be represented.
        let row_type = ETypeParser::parse(&rvd_spec.codec_spec.e_type)?;
        let row_schema =
            PairedSchema::from_raw_vtype(row_type.clone(), &rvd_spec.codec_spec.v_type)?;

        // Load top-level metadata for partition counts and version info
        let top_metadata_path = join_path(&table_path, "metadata.json.gz");
        debug!("Loading table metadata from {}", top_metadata_path);
        let table_metadata = Some(TableMetadata::from_path_cached_with_snapshot(
            &top_metadata_path,
            &table_path,
            cache.as_ref(),
            cache_opts.as_ref(),
            source_snapshot.as_ref(),
        )?);
        let partition_counts = table_metadata.as_ref().and_then(|m| m.partition_counts());
        debug!(
            "Partition counts from metadata: {}",
            if partition_counts.is_some() {
                "available"
            } else {
                "unavailable"
            }
        );

        Ok(HailTableSource {
            rows_path,
            table_path,
            rvd_spec,
            row_type,
            row_schema,
            index_readers: Arc::new(Mutex::new(HashMap::new())),
            block_maps: Arc::new(Mutex::new(HashMap::new())),
            partition_counts,
            table_metadata,
            metadata_cache: cache.map(Arc::new),
            cache_opts,
            source_snapshot,
        })
    }

    /// Get the RVD specification
    ///
    /// This provides access to Hail-specific metadata for inspection commands.
    pub fn rvd_spec(&self) -> &RVDComponentSpec {
        &self.rvd_spec
    }

    pub fn row_schema(&self) -> &PairedSchema {
        &self.row_schema
    }

    /// Get the top-level table metadata (version info, references path)
    pub fn table_metadata(&self) -> Option<&TableMetadata> {
        self.table_metadata.as_ref()
    }

    /// Load the globals component metadata without reading globals data.
    pub fn globals_rvd_spec(&self) -> Result<RVDComponentSpec> {
        let rel_path = self
            .table_metadata
            .as_ref()
            .and_then(|metadata| {
                metadata
                    .extra
                    .get("components")?
                    .get("globals")?
                    .get("rel_path")?
                    .as_str()
            })
            .unwrap_or("globals");
        let path = join_path(&join_path(&self.table_path, rel_path), "metadata.json.gz");
        RVDComponentSpec::from_path_with_snapshot(&path, self.source_snapshot.as_ref())
    }

    /// Codec that prevents row data decoding, if metadata inspection is the
    /// only supported capability for this table.
    pub fn unsupported_row_decode_codec(&self) -> Option<&'static str> {
        self.rvd_spec
            .codec_spec
            .buffer_spec
            .unsupported_decode_codec()
    }

    fn ensure_row_decode_supported(&self, operation: &str) -> Result<()> {
        if let Some(codec) = self.unsupported_row_decode_codec() {
            return Err(HailError::Codec(format!(
                "{operation} is not supported for rows encoded with {codec}; metadata-only inspection is supported"
            )));
        }
        Ok(())
    }

    fn index_uses_lz4hc(&self) -> bool {
        self.rvd_spec.index_spec.as_ref().is_some_and(|spec| {
            spec.leaf_codec.buffer_spec.uses_lz4hc()
                || spec.internal_node_codec.buffer_spec.uses_lz4hc()
        })
    }

    fn ensure_index_random_access_supported(&self, operation: &str) -> Result<()> {
        if self.index_uses_lz4hc() {
            return Err(HailError::Codec(format!(
                "{operation} via historical LZ4HC index virtual offsets is not qualified; sequential full-partition decoding is supported"
            )));
        }
        Ok(())
    }

    /// Check if partition counts are available without scanning index files
    pub fn has_fast_row_count(&self) -> bool {
        self.partition_counts.is_some()
    }

    /// Exact canonical URI of a rows partition. This accessor is intentionally
    /// narrow so safe orchestration never reconstructs manifest joins by suffix.
    pub fn row_partition_uri(&self, partition_idx: usize) -> Result<String> {
        let part_file = self.rvd_spec.part_files.get(partition_idx).ok_or_else(|| {
            HailError::InvalidFormat(format!(
                "row partition {partition_idx} is out of bounds for {} partitions",
                self.rvd_spec.part_files.len()
            ))
        })?;
        let parts_path = join_path(&self.rows_path, "parts");
        Ok(join_path(&parts_path, part_file))
    }

    /// Exact pinned source identity for one rows partition. Unpinned engines
    /// cannot provide publication authority and therefore fail closed.
    pub fn row_partition_source_object(
        &self,
        partition_idx: usize,
    ) -> Result<crate::io::SourceObject> {
        let uri = self.row_partition_uri(partition_idx)?;
        let snapshot = self.source_snapshot.as_ref().ok_or_else(|| {
            HailError::InvalidFormat(
                "row partition source identity requires a pinned source manifest".to_string(),
            )
        })?;
        Ok(snapshot.object(&uri)?.clone())
    }

    /// Get the path to a partition file.
    fn get_partition_path(&self, partition_idx: usize) -> String {
        self.row_partition_uri(partition_idx)
            .expect("partition index validated by caller")
    }

    /// Convert an EncodedValue key to KeyRanges for partition pruning
    fn key_to_ranges(&self, key: &EncodedValue) -> Result<Vec<KeyRange>> {
        let mut ranges = Vec::new();

        if let EncodedValue::Struct(fields) = key {
            for (field_name, field_value) in fields {
                if let Some(key_value) = self.encoded_to_key_value(field_value) {
                    ranges.push(KeyRange::point(field_name.clone(), key_value));
                }
            }
        }

        Ok(ranges)
    }

    /// Convert an EncodedValue to a KeyValue
    fn encoded_to_key_value(&self, value: &EncodedValue) -> Option<KeyValue> {
        match value {
            EncodedValue::Binary(b) => {
                Some(KeyValue::String(String::from_utf8_lossy(b).into_owned()))
            }
            EncodedValue::Int32(i) => Some(KeyValue::Int32(*i)),
            EncodedValue::Int64(i) => Some(KeyValue::Int64(*i)),
            EncodedValue::Float32(f) => Some(KeyValue::Float32(*f)),
            EncodedValue::Float64(f) => Some(KeyValue::Float64(*f)),
            EncodedValue::Boolean(b) => Some(KeyValue::Boolean(*b)),
            _ => None,
        }
    }

    /// Get or create an index reader for a partition
    fn get_index_reader(&self, partition_idx: usize) -> Result<Arc<IndexReader>> {
        let mut cache = self.index_readers.lock().unwrap();
        if let Some(reader) = cache.get(&partition_idx) {
            return Ok(reader.clone());
        }

        let index_spec = self
            .rvd_spec
            .index_spec
            .as_ref()
            .ok_or_else(|| HailError::Index("Table does not have an index".to_string()))?;

        // Get the partition file name and derive the index directory name
        let part_file = &self.rvd_spec.part_files[partition_idx];

        // Index directory is named like the partition file but with .idx extension
        // e.g., part-0-xxx -> part-0-xxx.idx
        let index_dir_name = format!("{}.idx", part_file);
        let index_base = resolve_rel_path(&self.rows_path, &index_spec.rel_path)?;
        let index_path = join_path(&index_base, &index_dir_name);

        let reader = Arc::new(IndexReader::new_from_path_cached_with_snapshot(
            &index_path,
            index_spec,
            self.metadata_cache.as_deref(),
            self.cache_opts.as_ref(),
            self.source_snapshot.as_ref(),
        )?);
        cache.insert(partition_idx, reader.clone());
        Ok(reader)
    }

    /// Get or create a block map for a partition
    fn get_block_map(&self, partition_idx: usize) -> Result<Arc<BlockMap>> {
        let mut cache = self.block_maps.lock().unwrap();
        if let Some(map) = cache.get(&partition_idx) {
            return Ok(map.clone());
        }

        let part_path = self.get_partition_path(partition_idx);
        let block_map = Arc::new(BlockMap::build_from_path_with_snapshot(
            &part_path,
            self.source_snapshot.as_ref(),
        )?);
        cache.insert(partition_idx, block_map.clone());
        Ok(block_map)
    }

    /// Read a row from a partition file at a specific virtual offset
    ///
    /// The offset is a Hail virtual offset: high 48 bits = compressed file offset,
    /// low 16 bits = byte offset within the decompressed block.
    fn read_row_at_offset(
        &self,
        partition_idx: usize,
        virtual_offset: i64,
    ) -> Result<EncodedValue> {
        let part_path = self.get_partition_path(partition_idx);

        // Decode virtual offset: high 48 bits = file offset, low 16 bits = local offset
        let file_offset = (virtual_offset as u64) >> 16;
        let local_offset = (virtual_offset & 0xFFFF) as usize;

        // Use the full buffer stack so rows spanning block boundaries are handled.
        // Seek to the compressed block, then skip local_offset decompressed bytes.
        let mut reader =
            crate::io::get_reader_with_snapshot(&part_path, self.source_snapshot.as_ref())?;
        use std::io::Seek;
        reader.seek(std::io::SeekFrom::Start(file_offset))?;
        decode_record_at(
            reader,
            local_offset,
            &self.rvd_spec.codec_spec.buffer_spec,
            &self.row_type,
        )
    }

    /// Internal method to create a partition stream
    fn create_partition_stream(
        &self,
        partition_idx: usize,
        ranges: &[KeyRange],
    ) -> Result<PartitionStream> {
        self.create_partition_stream_with_intervals(partition_idx, ranges, None)
    }

    /// Internal method to create a partition stream with interval filtering
    fn create_partition_stream_with_intervals(
        &self,
        partition_idx: usize,
        ranges: &[KeyRange],
        intervals: Option<Arc<IntervalList>>,
    ) -> Result<PartitionStream> {
        let part_file = &self.rvd_spec.part_files[partition_idx];
        let parts_path = join_path(&self.rows_path, "parts");
        let part_path = join_path(&parts_path, part_file);

        let reader =
            crate::io::get_reader_with_snapshot(&part_path, self.source_snapshot.as_ref())?;
        let buffer = BufferBuilder::from_reader(reader)
            .build_from_spec(&self.rvd_spec.codec_spec.buffer_spec)?;

        Ok(PartitionStream::with_intervals(
            buffer,
            self.row_type.clone(),
            ranges.to_vec(),
            intervals,
            0,
        ))
    }
}

/// Construct an EncodedValue seek key from an IntervalList for index seeking.
///
/// For locus-keyed tables, builds a Struct key with the minimum (contig, position)
/// from the intervals that could appear in a given partition. Returns None if
/// a seek key can't be constructed.
fn build_seek_key_from_intervals(
    intervals: &IntervalList,
    key_fields: &[String],
) -> Option<EncodedValue> {
    // Only works for locus-keyed tables (key starts with "locus")
    if key_fields.is_empty() || key_fields[0] != "locus" {
        return None;
    }

    // Find the minimum start position across all contigs
    // Since partition pruning already narrowed to relevant partitions,
    // we use the global minimum as a conservative seek target
    let mut min_contig: Option<&str> = None;
    let mut min_pos: Option<i32> = None;

    for contig in intervals.contigs() {
        if let Some(ranges) = intervals.intervals_for_contig(contig) {
            if let Some(first_range) = ranges.first() {
                let start = *first_range.start();
                match (&min_contig, &min_pos) {
                    (None, _) => {
                        min_contig = Some(contig);
                        min_pos = Some(start);
                    }
                    (Some(mc), Some(mp)) => {
                        if contig.as_str() < *mc || (contig.as_str() == *mc && start < *mp) {
                            min_contig = Some(contig);
                            min_pos = Some(start);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    let contig = min_contig?;
    let pos = min_pos?;

    Some(EncodedValue::Struct(vec![(
        "locus".to_string(),
        EncodedValue::Struct(vec![
            (
                "contig".to_string(),
                EncodedValue::Binary(contig.as_bytes().to_vec()),
            ),
            ("position".to_string(), EncodedValue::Int32(pos)),
        ]),
    )]))
}

impl DataSource for HailTableSource {
    fn row_type(&self) -> &EncodedType {
        &self.row_type
    }

    fn globals(&self) -> Result<EncodedValue> {
        // Load globals from the metadata-declared component path.
        let globals_rel_path = self
            .table_metadata
            .as_ref()
            .and_then(|metadata| {
                metadata
                    .extra
                    .get("components")?
                    .get("globals")?
                    .get("rel_path")?
                    .as_str()
            })
            .unwrap_or("globals");
        let globals_path = join_path(&self.table_path, globals_rel_path);
        let globals_metadata_path = join_path(&globals_path, "metadata.json.gz");

        // Load globals metadata
        let globals_spec = RVDComponentSpec::from_path_with_snapshot(
            &globals_metadata_path,
            self.source_snapshot.as_ref(),
        )?;
        if let Some(codec) = globals_spec
            .codec_spec
            .buffer_spec
            .unsupported_decode_codec()
        {
            return Err(HailError::Codec(format!(
                "globals decoding is not supported for data encoded with {codec}; metadata-only inspection is supported"
            )));
        }

        // Parse the globals type from the codec spec
        let globals_type = ETypeParser::parse(&globals_spec.codec_spec.e_type)?;

        // Get the partition file path (globals typically has only one partition)
        if globals_spec.part_files.is_empty() {
            return Ok(EncodedValue::Struct(vec![]));
        }
        let parts_path = join_path(&globals_path, "parts");
        let part_path = join_path(&parts_path, &globals_spec.part_files[0]);

        // Build buffer and decode
        let reader =
            crate::io::get_reader_with_snapshot(&part_path, self.source_snapshot.as_ref())?;
        let mut buffer = BufferBuilder::from_reader(reader)
            .build_from_spec(&globals_spec.codec_spec.buffer_spec)?;

        // Hail partition streams always start with a row-present byte per row,
        // even for globals (which is a single-row partition). Consume it before
        // decoding, just like PartitionStream does.
        let row_present = buffer.read_bool()?;
        if !row_present {
            return Ok(EncodedValue::Null);
        }
        globals_type.read_present_value(&mut buffer)
    }

    fn key_fields(&self) -> &[String] {
        &self.rvd_spec.key
    }

    fn num_partitions(&self) -> usize {
        self.rvd_spec.part_files.len()
    }

    #[instrument(skip_all)]
    fn total_rows(&self) -> Option<usize> {
        // Fast path: use partition counts from top-level metadata (no extra I/O)
        if let Some(counts) = &self.partition_counts {
            return Some(counts.iter().sum());
        }

        // An infallible Option-returning API cannot safely represent snapshot
        // identity failures, so never attempt index reads here in snapshot mode.
        if self.source_snapshot.is_some() {
            return None;
        }

        // Fallback: fetch each partition's index metadata (slow for remote tables)
        let index_spec = self.rvd_spec.index_spec.as_ref()?;
        let index_base = resolve_rel_path(&self.rows_path, &index_spec.rel_path).ok()?;

        let total: usize = self
            .rvd_spec
            .part_files
            .par_iter()
            .map(|part_file| {
                let metadata_path =
                    join_path(&index_base, &format!("{}.idx/metadata.json.gz", part_file));
                match crate::index::IndexMetadata::from_path(&metadata_path) {
                    Ok(meta) => meta.n_keys,
                    Err(e) => {
                        warn!("Failed to read index metadata for {}: {}", part_file, e);
                        0
                    }
                }
            })
            .sum();

        Some(total)
    }

    fn scan_partition_stream(
        &self,
        partition_idx: usize,
        ranges: &[KeyRange],
    ) -> Result<Box<dyn Iterator<Item = Result<EncodedValue>> + Send>> {
        self.ensure_row_decode_supported("row scanning")?;
        let stream = self.create_partition_stream(partition_idx, ranges)?;
        Ok(Box::new(stream))
    }

    #[instrument(skip_all, fields(num_ranges = ranges.len(), has_intervals = intervals.is_some()))]
    fn query_stream_with_intervals(
        &self,
        ranges: &[KeyRange],
        intervals: Option<Arc<IntervalList>>,
    ) -> Result<Box<dyn Iterator<Item = Result<EncodedValue>> + Send>> {
        self.ensure_row_decode_supported("row querying")?;
        let matching_partitions = filter_partitions_with_intervals(
            &self.rvd_spec.range_bounds,
            ranges,
            intervals.as_deref(),
        );

        info!(
            "query_stream: {} partitions matched filter",
            matching_partitions.len()
        );

        // Use a bounded channel for backpressure
        let (tx, rx) = crossbeam_channel::bounded(100);

        // Capture necessary state for the thread
        let rows_path = self.rows_path.clone();
        let part_files = self.rvd_spec.part_files.clone();
        let row_type = self.row_type.clone();
        let row_buffer_spec = self.rvd_spec.codec_spec.buffer_spec.clone();
        let ranges = ranges.to_vec();
        // Real Hail-produced historical LZ4HC index virtual offsets have not
        // been qualified. Preserve sequential interval scans for those tables.
        let has_index = self.rvd_spec.index_spec.is_some() && !self.index_uses_lz4hc();
        let index_readers = self.index_readers.clone();
        let block_maps = self.block_maps.clone();
        let index_spec = self.rvd_spec.index_spec.clone();
        let key_fields = self.rvd_spec.key.clone();
        let metadata_cache = self.metadata_cache.clone();
        let cache_opts = self.cache_opts.clone();
        let source_snapshot = self.source_snapshot.clone();

        // Pre-compute seek key from intervals (if available)
        let seek_key = intervals
            .as_ref()
            .and_then(|ivl| build_seek_key_from_intervals(ivl, &key_fields));

        // Codec, version, corruption, and snapshot-identity failures must not
        // be converted to a silent full-scan fallback.
        if has_index && seek_key.is_some() {
            for &partition_idx in &matching_partitions {
                self.get_index_reader(partition_idx)?;
            }
        }

        let num_partitions = matching_partitions.len();

        std::thread::spawn(move || {
            info!(
                "Background query thread started. Processing {} partitions (index_seeking={}).",
                num_partitions,
                has_index && seek_key.is_some()
            );

            // Helper to get or create index reader for a partition
            let get_index_reader = |partition_idx: usize| -> crate::Result<Arc<IndexReader>> {
                {
                    let cache = index_readers.lock().unwrap();
                    if let Some(reader) = cache.get(&partition_idx) {
                        return Ok(reader.clone());
                    }
                }
                let spec = index_spec
                    .as_ref()
                    .ok_or_else(|| HailError::Index("Table does not have an index".to_string()))?;
                let part_file = &part_files[partition_idx];
                let index_dir_name = format!("{}.idx", part_file);
                let index_base = resolve_rel_path(&rows_path, &spec.rel_path)?;
                let index_path = join_path(&index_base, &index_dir_name);
                let reader = Arc::new(IndexReader::new_from_path_cached_with_snapshot(
                    &index_path,
                    spec,
                    metadata_cache.as_deref(),
                    cache_opts.as_ref(),
                    source_snapshot.as_ref(),
                )?);
                let mut cache = index_readers.lock().unwrap();
                cache.insert(partition_idx, reader.clone());
                Ok(reader)
            };

            // Helper to get or create block map for a partition
            let get_block_map =
                |partition_idx: usize, part_path: &str| -> crate::Result<Arc<BlockMap>> {
                    {
                        let cache = block_maps.lock().unwrap();
                        if let Some(map) = cache.get(&partition_idx) {
                            return Ok(map.clone());
                        }
                    }
                    let map = Arc::new(BlockMap::build_from_path_with_snapshot(
                        part_path,
                        source_snapshot.as_ref(),
                    )?);
                    let mut cache = block_maps.lock().unwrap();
                    cache.insert(partition_idx, map.clone());
                    Ok(map)
                };

            // Process partitions in parallel using rayon
            matching_partitions
                .into_par_iter()
                .for_each_with(tx, |sender, idx| {
                    let _span = info_span!("partition_worker", partition = idx).entered();
                    let partition_start = std::time::Instant::now();

                    let part_file = &part_files[idx];
                    let parts_path = join_path(&rows_path, "parts");
                    let part_path = join_path(&parts_path, part_file);

                    // Try index-seeking path
                    let seek_result = if has_index {
                        seek_key.as_ref().and_then(|key| {
                            let reader = match get_index_reader(idx) {
                                Ok(r) => r,
                                Err(e) => { debug!("Partition {}: index reader error: {}", idx, e); return None; }
                            };
                            let seek_result = reader.seek_lower_bound(key);
                            let virtual_offset = match seek_result {
                                Ok(Some(o)) => o,
                                Ok(None) => { debug!("Partition {}: seek_lower_bound returned None", idx); return None; }
                                Err(e) => { debug!("Partition {}: seek_lower_bound error: {}", idx, e); return None; }
                            };
                            // Index stores virtual offsets: high 48 bits = compressed file offset, low 16 bits = offset within decompressed block
                            let file_offset = (virtual_offset as u64) >> 16;
                            let local_offset = (virtual_offset & 0xFFFF) as usize;
                            debug!(
                                "Partition {}: virtual_offset={}, file_offset={} ({:.1} MB), local_offset={}",
                                idx, virtual_offset, file_offset, file_offset as f64 / 1024.0 / 1024.0, local_offset
                            );
                            Some((file_offset, local_offset))
                        })
                    } else {
                        None
                    };

                    let open_start = std::time::Instant::now();
                    let buffer_and_offset = {
                        let _open_span = info_span!("partition_open", partition = idx).entered();
                        match seek_result {
                            Some((file_offset, local_offset)) => {
                                // Seeked path: open reader at the target block
                                (|| -> crate::Result<_> {
                                    let mut reader = crate::io::get_reader_with_snapshot(
                                        &part_path,
                                        source_snapshot.as_ref(),
                                    )?;
                                    use std::io::Seek;
                                    reader.seek(std::io::SeekFrom::Start(file_offset))?;
                                    let buffer = BufferBuilder::from_reader(reader)
                                        .build_from_spec(&row_buffer_spec)?;
                                    Ok((buffer, local_offset))
                                })()
                            }
                            None => {
                                // Fallback: full scan from offset 0 under the
                                // same explicit source identity.
                                crate::io::get_reader_with_snapshot(
                                    &part_path,
                                    source_snapshot.as_ref(),
                                )
                                .and_then(|reader| {
                                    BufferBuilder::from_reader(reader)
                                        .build_from_spec(&row_buffer_spec)
                                        .map(|buffer| (buffer, 0usize))
                                })
                            }
                        }
                    };
                    let open_elapsed = open_start.elapsed();

                    match buffer_and_offset {
                        Ok((buffer, local_offset)) => {
                            debug!(
                                "Partition {} opened in {:?} (seek_offset={})",
                                idx, open_elapsed, local_offset
                            );
                            let stream = PartitionStream::with_intervals(
                                buffer,
                                row_type.clone(),
                                ranges.clone(),
                                intervals.clone(),
                                local_offset,
                            );

                            let _decode_span = info_span!("partition_decode", partition = idx).entered();
                            let decode_start = std::time::Instant::now();
                            let mut row_count = 0;
                            for row in stream {
                                if sender.send(row).is_err() {
                                    debug!("Partition {} sender dropped", idx);
                                    break;
                                }
                                row_count += 1;
                            }
                            debug!(
                                "Partition {} finished: {} rows decoded in {:?} (total {:?})",
                                idx, row_count, decode_start.elapsed(), partition_start.elapsed()
                            );
                        }
                        Err(e) => {
                            warn!("Failed to open partition {}: {}", idx, e);
                            let _ = sender.send(Err(e));
                        }
                    }
                });

            info!("Background query thread finished");
        });

        Ok(Box::new(rx.into_iter()))
    }

    #[instrument(skip_all, fields(num_ranges = ranges.len(), has_intervals = intervals.is_some(), has_projection = decode_projection.is_some()))]
    fn query_stream_with_projection(
        &self,
        ranges: &[KeyRange],
        intervals: Option<Arc<IntervalList>>,
        decode_projection: Option<Arc<ProjectionTree>>,
    ) -> Result<Box<dyn Iterator<Item = Result<EncodedValue>> + Send>> {
        self.ensure_row_decode_supported("projected row querying")?;
        let matching_partitions = filter_partitions_with_intervals(
            &self.rvd_spec.range_bounds,
            ranges,
            intervals.as_deref(),
        );

        info!(
            "query_stream_projected: {} partitions matched filter (decode_projection={})",
            matching_partitions.len(),
            decode_projection.is_some()
        );

        let (tx, rx) = crossbeam_channel::bounded(100);

        let rows_path = self.rows_path.clone();
        let part_files = self.rvd_spec.part_files.clone();
        let row_type = self.row_type.clone();
        let row_buffer_spec = self.rvd_spec.codec_spec.buffer_spec.clone();
        let ranges = ranges.to_vec();
        let has_index = self.rvd_spec.index_spec.is_some() && !self.index_uses_lz4hc();
        let index_readers = self.index_readers.clone();
        let index_spec = self.rvd_spec.index_spec.clone();
        let key_fields = self.rvd_spec.key.clone();
        let metadata_cache = self.metadata_cache.clone();
        let cache_opts = self.cache_opts.clone();
        let source_snapshot = self.source_snapshot.clone();

        let seek_key = intervals
            .as_ref()
            .and_then(|ivl| build_seek_key_from_intervals(ivl, &key_fields));

        if has_index && seek_key.is_some() {
            for &partition_idx in &matching_partitions {
                self.get_index_reader(partition_idx)?;
            }
        }

        let num_partitions = matching_partitions.len();

        std::thread::spawn(move || {
            info!(
                "Background projected query thread started. Processing {} partitions.",
                num_partitions
            );

            let get_index_reader = |partition_idx: usize| -> crate::Result<Arc<IndexReader>> {
                {
                    let cache = index_readers.lock().unwrap();
                    if let Some(reader) = cache.get(&partition_idx) {
                        return Ok(reader.clone());
                    }
                }
                let spec = index_spec
                    .as_ref()
                    .ok_or_else(|| HailError::Index("Table does not have an index".to_string()))?;
                let part_file = &part_files[partition_idx];
                let index_dir_name = format!("{}.idx", part_file);
                let index_base = resolve_rel_path(&rows_path, &spec.rel_path)?;
                let index_path = join_path(&index_base, &index_dir_name);
                let reader = Arc::new(IndexReader::new_from_path_cached_with_snapshot(
                    &index_path,
                    spec,
                    metadata_cache.as_deref(),
                    cache_opts.as_ref(),
                    source_snapshot.as_ref(),
                )?);
                let mut cache = index_readers.lock().unwrap();
                cache.insert(partition_idx, reader.clone());
                Ok(reader)
            };

            matching_partitions
                .into_par_iter()
                .for_each_with(tx, |sender, idx| {
                    let _span = info_span!("partition_worker_projected", partition = idx).entered();

                    let part_file = &part_files[idx];
                    let parts_path = join_path(&rows_path, "parts");
                    let part_path = join_path(&parts_path, part_file);

                    let seek_result = if has_index {
                        seek_key.as_ref().and_then(|key| {
                            let reader = match get_index_reader(idx) {
                                Ok(r) => r,
                                Err(e) => {
                                    debug!("Partition {}: index reader error: {}", idx, e);
                                    return None;
                                }
                            };
                            let virtual_offset = match reader.seek_lower_bound(key) {
                                Ok(Some(o)) => o,
                                Ok(None) => {
                                    return None;
                                }
                                Err(e) => {
                                    debug!("Partition {}: seek error: {}", idx, e);
                                    return None;
                                }
                            };
                            let file_offset = (virtual_offset as u64) >> 16;
                            let local_offset = (virtual_offset & 0xFFFF) as usize;
                            Some((file_offset, local_offset))
                        })
                    } else {
                        None
                    };

                    let buffer_and_offset = {
                        let _open_span = info_span!("partition_open", partition = idx).entered();
                        match seek_result {
                            Some((file_offset, local_offset)) => (|| -> crate::Result<_> {
                                let mut reader = crate::io::get_reader_with_snapshot(
                                    &part_path,
                                    source_snapshot.as_ref(),
                                )?;
                                use std::io::Seek;
                                reader.seek(std::io::SeekFrom::Start(file_offset))?;
                                let buffer = BufferBuilder::from_reader(reader)
                                    .build_from_spec(&row_buffer_spec)?;
                                Ok((buffer, local_offset))
                            })(),
                            None => crate::io::get_reader_with_snapshot(
                                &part_path,
                                source_snapshot.as_ref(),
                            )
                            .and_then(|reader| {
                                BufferBuilder::from_reader(reader)
                                    .build_from_spec(&row_buffer_spec)
                                    .map(|buffer| (buffer, 0usize))
                            }),
                        }
                    };

                    match buffer_and_offset {
                        Ok((buffer, local_offset)) => {
                            let _decode_span =
                                info_span!("partition_decode", partition = idx).entered();
                            let stream = PartitionStream::with_intervals(
                                buffer,
                                row_type.clone(),
                                ranges.clone(),
                                intervals.clone(),
                                local_offset,
                            )
                            .with_decode_projection(decode_projection.clone());

                            for row in stream {
                                if sender.send(row).is_err() {
                                    break;
                                }
                            }
                        }
                        Err(e) => {
                            warn!("Failed to open partition {}: {}", idx, e);
                            let _ = sender.send(Err(e));
                        }
                    }
                });

            info!("Background projected query thread finished");
        });

        Ok(Box::new(rx.into_iter()))
    }

    fn query_stream_sorted(
        &self,
        ranges: &[KeyRange],
    ) -> Result<Box<dyn Iterator<Item = Result<EncodedValue>> + Send>> {
        self.query_stream_sorted_with_projection(ranges, None, None)
    }

    fn query_stream_sorted_with_projection(
        &self,
        ranges: &[KeyRange],
        intervals: Option<Arc<IntervalList>>,
        decode_projection: Option<Arc<ProjectionTree>>,
    ) -> Result<Box<dyn Iterator<Item = Result<EncodedValue>> + Send>> {
        self.ensure_row_decode_supported("deterministic row querying")?;
        // Sequential iteration through physical partitions is the canonical
        // prefix order for bounded legacy exports. Hail keyed tables preserve
        // global key order in this same partition/file order; unkeyed tables
        // receive a stable physical prefix.
        let matching_partitions = filter_partitions_with_intervals(
            &self.rvd_spec.range_bounds,
            ranges,
            intervals.as_deref(),
        );

        info!(
            "query_stream_deterministic: {} partitions matched filter (sequential)",
            matching_partitions.len()
        );

        let iter = SortedPartitionIterator::new_with_projection(
            matching_partitions,
            self.rows_path.clone(),
            self.rvd_spec.part_files.clone(),
            self.row_type.clone(),
            self.rvd_spec.codec_spec.buffer_spec.clone(),
            ranges.to_vec(),
            intervals,
            decode_projection,
            self.source_snapshot.clone(),
        );

        Ok(Box::new(iter))
    }

    #[instrument(skip_all)]
    fn lookup(&self, key: &EncodedValue) -> Result<Option<EncodedValue>> {
        self.ensure_row_decode_supported("row lookup")?;
        self.ensure_index_random_access_supported("row lookup")?;
        // For point lookups, skip partition pruning if there's only one partition
        let matching_partitions = if self.rvd_spec.part_files.len() == 1 {
            vec![0]
        } else {
            let key_ranges = self.key_to_ranges(key)?;
            filter_partitions(&self.rvd_spec.range_bounds, &key_ranges)
        };

        if matching_partitions.is_empty() {
            return Ok(None);
        }

        // For point lookups, we expect at most one partition to match
        for partition_idx in matching_partitions {
            // Get index reader for this partition
            let reader = self.get_index_reader(partition_idx)?;
            let offset_opt = reader.lookup(key)?;

            if let Some(data_offset) = offset_opt {
                // Read the row from the partition file at the given offset
                let row = self.read_row_at_offset(partition_idx, data_offset)?;
                return Ok(Some(row));
            }
        }

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    fn copy_tree(source: &std::path::Path, destination: &std::path::Path) {
        std::fs::create_dir_all(destination).unwrap();
        for entry in std::fs::read_dir(source).unwrap() {
            let entry = entry.unwrap();
            let target = destination.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_tree(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }

    fn update_gzipped_json(
        metadata_path: &std::path::Path,
        update: impl FnOnce(&mut serde_json::Value),
    ) {
        let mut decoder = flate2::read::GzDecoder::new(std::fs::File::open(metadata_path).unwrap());
        let mut json = Vec::new();
        decoder.read_to_end(&mut json).unwrap();
        let mut value: serde_json::Value = serde_json::from_slice(&json).unwrap();
        update(&mut value);

        let mut encoder = flate2::write::GzEncoder::new(
            std::fs::File::create(metadata_path).unwrap(),
            flate2::Compression::default(),
        );
        encoder
            .write_all(&serde_json::to_vec(&value).unwrap())
            .unwrap();
        encoder.finish().unwrap();
    }

    fn set_data_compression(metadata_path: &std::path::Path, codec_name: &str) {
        update_gzipped_json(metadata_path, |value| {
            value["_codecSpec"]["_bufferSpec"]["child"]["child"]["name"] =
                serde_json::json!(codec_name);
        });
    }

    fn set_index_compression(metadata_path: &std::path::Path, codec_name: &str) {
        update_gzipped_json(metadata_path, |value| {
            for codec in ["_leafCodec", "_internalNodeCodec"] {
                value["_indexSpec"][codec]["_bufferSpec"]["child"]["child"]["name"] =
                    serde_json::json!(codec_name);
            }
        });
    }

    /// Transcode the fixture's StreamBlock payloads and return old-to-new
    /// physical block offsets. This is fixture construction, not production
    /// qualification of historical Hail bytes.
    fn transcode_zstd_part_as_lz4hc(part_path: &std::path::Path) -> Vec<(u64, u64)> {
        let source = std::fs::read(part_path).unwrap();
        let mut position = 0;
        let mut output = Vec::new();
        let mut block_offsets = Vec::new();
        while position < source.len() {
            let old_offset = position as u64;
            let new_offset = output.len() as u64;
            let outer_len =
                u32::from_le_bytes(source[position..position + 4].try_into().unwrap()) as usize;
            position += 4;
            let payload = &source[position..position + outer_len];
            position += outer_len;
            let expected = i32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
            let decoded = zstd::decode_all(&payload[4..]).unwrap();
            assert_eq!(decoded.len(), expected);
            let compressed = lz4_flex::block::compress(&decoded);
            let lz4_outer_len = 4 + compressed.len();
            output.extend_from_slice(&(lz4_outer_len as u32).to_le_bytes());
            output.extend_from_slice(&(decoded.len() as i32).to_le_bytes());
            output.extend_from_slice(&compressed);
            block_offsets.push((old_offset, new_offset));
        }
        std::fs::write(part_path, output).unwrap();
        block_offsets
    }

    fn make_lz4hc_fixture(destination: &std::path::Path) {
        copy_tree(
            std::path::Path::new("tests/fixtures/tiny-keyed.ht"),
            destination,
        );
        for component in ["rows", "globals"] {
            let metadata_path = destination.join(component).join("metadata.json.gz");
            set_data_compression(&metadata_path, "LZ4HCBlockBufferSpec");
            transcode_zstd_part_as_lz4hc(&destination.join(component).join("parts").join("part-0"));
        }

        let rows_metadata = destination.join("rows/metadata.json.gz");
        set_index_compression(&rows_metadata, "LZ4HCBlockBufferSpec");
        let offsets = transcode_zstd_part_as_lz4hc(&destination.join("index/part-0.idx/index"));
        update_gzipped_json(
            &destination.join("index/part-0.idx/metadata.json.gz"),
            |value| {
                let old_root = value["rootOffset"].as_u64().unwrap();
                value["fileVersion"] = serde_json::json!(65_792);
                value["rootOffset"] = serde_json::json!(offsets
                    .iter()
                    .find_map(|(old, new)| (*old == old_root).then_some(*new))
                    .expect("fixture rootOffset must point to a physical block boundary"));
            },
        );
    }

    fn first_fixture_key() -> EncodedValue {
        EncodedValue::Struct(vec![
            (
                "gene_id".to_string(),
                EncodedValue::Binary(b"ENSG00000066468".to_vec()),
            ),
            ("chrom".to_string(), EncodedValue::Binary(b"10".to_vec())),
            ("start".to_string(), EncodedValue::Int32(121478332)),
        ])
    }

    fn second_fixture_key() -> EncodedValue {
        EncodedValue::Struct(vec![
            (
                "gene_id".to_string(),
                EncodedValue::Binary(b"ENSG00000141510".to_vec()),
            ),
            ("chrom".to_string(), EncodedValue::Binary(b"17".to_vec())),
            ("start".to_string(), EncodedValue::Int32(7668402)),
        ])
    }

    fn snapshot_for_tree(root: &std::path::Path) -> crate::io::SourceSnapshot {
        use sha2::{Digest, Sha256};

        fn collect(path: &std::path::Path, objects: &mut Vec<crate::io::SourceObject>) {
            for entry in std::fs::read_dir(path).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    collect(&entry.path(), objects);
                } else {
                    let bytes = std::fs::read(entry.path()).unwrap();
                    let sha256: String = Sha256::digest(&bytes)
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect();
                    objects.push(crate::io::SourceObject {
                        uri: entry.path().to_string_lossy().to_string(),
                        version: "local-fixture-v1".to_string(),
                        etag: sha256.clone(),
                        size: bytes.len() as u64,
                        crc32c: None,
                        sha256: Some(sha256),
                    });
                }
            }
        }

        let mut objects = Vec::new();
        collect(root, &mut objects);
        let manifest = crate::io::SourceManifest::new(objects).unwrap();
        let digest = manifest.digest_sha256().unwrap();
        crate::io::SourceSnapshot::new(manifest, &digest).unwrap()
    }

    #[test]
    fn malformed_existing_top_metadata_fails_with_object_and_field_path() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path().join("malformed-top.ht");
        std::fs::create_dir_all(table.join("rows")).unwrap();
        std::fs::copy(
            "tests/fixtures/tiny-keyed.ht/rows/metadata.json.gz",
            table.join("rows/metadata.json.gz"),
        )
        .unwrap();
        std::fs::write(
            table.join("metadata.json.gz"),
            br#"{
                "file_version": 67328,
                "references_rel_path": "references"
            }"#,
        )
        .unwrap();

        let error = match HailTableSource::new(table.to_str().unwrap()) {
            Ok(_) => panic!("malformed top metadata unexpectedly opened"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("metadata.json.gz"), "{error}");
        assert!(error.contains("hail_version"), "{error}");
    }

    #[test]
    fn snapshot_pins_metadata_globals_rows_indexes_and_all_scan_builders() {
        use crate::projection::FieldPath;

        let temp = tempfile::tempdir().unwrap();
        let table = temp.path().join("snapshot.ht");
        copy_tree(std::path::Path::new("tests/fixtures/tiny-keyed.ht"), &table);
        let snapshot = snapshot_for_tree(&table);
        let source = HailTableSource::open_with_snapshot(
            table.to_str().unwrap(),
            Some(CacheOptions::default()),
            Some(snapshot.clone()),
        )
        .unwrap();

        assert!(source.globals_rvd_spec().is_ok());
        assert!(source.globals().is_ok());
        assert_eq!(source.scan_partition_stream(0, &[]).unwrap().count(), 2);
        assert_eq!(source.query_stream(&[]).unwrap().count(), 2);
        let projection = Arc::new(ProjectionTree::from_fields(&[
            FieldPath::parse("gene_id").unwrap()
        ]));
        assert_eq!(
            source
                .query_stream_with_projection(&[], None, Some(projection))
                .unwrap()
                .count(),
            2
        );
        assert_eq!(source.query_stream_sorted(&[]).unwrap().count(), 2);
        let key = EncodedValue::Struct(vec![
            (
                "gene_id".to_string(),
                EncodedValue::Binary(b"ENSG00000066468".to_vec()),
            ),
            ("chrom".to_string(), EncodedValue::Binary(b"10".to_vec())),
            ("start".to_string(), EncodedValue::Int32(121478332)),
        ]);
        assert!(source.lookup(&key).unwrap().is_some());

        // Mutation after open is caught at the next object boundary, before decode.
        let part = table.join("rows/parts/part-0");
        let mut bytes = std::fs::read(&part).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        std::fs::write(&part, bytes).unwrap();
        let error = match source.scan_partition_stream(0, &[]) {
            Ok(_) => panic!("mutated snapshot partition unexpectedly opened"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("SHA-256 mismatch"), "{error}");
    }

    #[test]
    fn deterministic_stream_repeats_the_same_projected_prefix() {
        use crate::projection::FieldPath;

        let source = HailTableSource::new("tests/fixtures/tiny-keyed.ht").unwrap();
        let prefix = || {
            let projection = Arc::new(ProjectionTree::from_fields(&[
                FieldPath::parse("gene_id").unwrap()
            ]));
            source
                .query_stream_sorted_with_projection(&[], None, Some(projection))
                .unwrap()
                .take(1)
                .collect::<Result<Vec<_>>>()
                .unwrap()
        };

        let first = prefix();
        let second = prefix();
        assert_eq!(first, second);
        let EncodedValue::Struct(fields) = &first[0] else {
            panic!("expected projected struct")
        };
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].0, "gene_id");
    }

    #[test]
    fn snapshot_fails_on_missing_or_wrong_sized_metadata_identity() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path().join("snapshot.ht");
        copy_tree(std::path::Path::new("tests/fixtures/tiny-keyed.ht"), &table);
        let snapshot = snapshot_for_tree(&table);
        let mut missing_manifest = snapshot.manifest().clone();
        missing_manifest
            .objects
            .retain(|object| !object.uri.ends_with("/rows/metadata.json.gz"));
        let digest = missing_manifest.digest_sha256().unwrap();
        let missing = crate::io::SourceSnapshot::new(missing_manifest, &digest).unwrap();
        let error =
            match HailTableSource::open_with_snapshot(table.to_str().unwrap(), None, Some(missing))
            {
                Ok(_) => panic!("missing metadata identity unexpectedly opened"),
                Err(error) => error.to_string(),
            };
        assert!(error.contains("no object identity"), "{error}");

        let mut wrong_manifest = snapshot.manifest().clone();
        let top_metadata = table.join("metadata.json.gz").to_string_lossy().to_string();
        wrong_manifest
            .objects
            .iter_mut()
            .find(|object| object.uri == top_metadata)
            .unwrap()
            .size += 1;
        let digest = wrong_manifest.digest_sha256().unwrap();
        let wrong = crate::io::SourceSnapshot::new(wrong_manifest, &digest).unwrap();
        let error =
            match HailTableSource::open_with_snapshot(table.to_str().unwrap(), None, Some(wrong)) {
                Ok(_) => panic!("wrong metadata size unexpectedly opened"),
                Err(error) => error.to_string(),
            };
        assert!(error.contains("size mismatch"), "{error}");
    }

    #[test]
    fn synthetic_historical_lz4hc_rows_decode_but_public_index_access_stays_guarded() {
        use crate::projection::FieldPath;

        let temp = tempfile::tempdir().unwrap();
        let table = temp.path().join("historical.ht");
        make_lz4hc_fixture(&table);

        let source = HailTableSource::new(table.to_str().unwrap()).unwrap();
        assert_eq!(source.unsupported_row_decode_codec(), None);
        assert_eq!(source.table_metadata().unwrap().file_version, 67328);
        assert_eq!(source.key_fields(), ["gene_id", "chrom", "start"]);
        assert!(source.globals().is_ok());

        let scanned: Vec<_> = source.scan_partition_stream(0, &[]).unwrap().collect();
        assert_eq!(scanned.len(), 2);
        assert!(scanned.iter().all(Result::is_ok));

        let parallel: Vec<_> = source.query_stream(&[]).unwrap().collect();
        assert_eq!(parallel.len(), 2);
        assert!(parallel.iter().all(Result::is_ok));

        let projection = Arc::new(ProjectionTree::from_fields(&[
            FieldPath::parse("gene_id").unwrap()
        ]));
        let projected: Vec<_> = source
            .query_stream_with_projection(&[], None, Some(projection))
            .unwrap()
            .collect();
        assert_eq!(projected.len(), 2);
        assert!(projected.iter().all(Result::is_ok));

        let sorted: Vec<_> = source.query_stream_sorted(&[]).unwrap().collect();
        assert_eq!(sorted.len(), 2);
        assert!(sorted.iter().all(Result::is_ok));

        // This synthetic fixture proves only decoder mechanics. It now carries
        // the historical 1.1.0 fileVersion and contains a root plus leaf in
        // separate compressed blocks, but it is not Hail-produced evidence.
        let index_reader = IndexReader::new(
            table.join("index/part-0.idx"),
            source.rvd_spec().index_spec.as_ref().unwrap(),
        )
        .unwrap();
        assert_eq!(index_reader.metadata().file_version, 65_792);
        assert_eq!(index_reader.metadata().height, 2);
        for (expected, key) in scanned
            .iter()
            .map(|row| row.as_ref().unwrap())
            .zip([first_fixture_key(), second_fixture_key()])
        {
            let row_offset = index_reader
                .lookup(&key)
                .unwrap()
                .expect("synthetic historical index should contain the retained key");
            let indexed_row = source.read_row_at_offset(0, row_offset).unwrap();
            assert_eq!(&indexed_row, expected);
        }

        let error = source.lookup(&first_fixture_key()).unwrap_err().to_string();
        assert!(error.contains("not qualified"), "{error}");
        assert!(error.contains("sequential full-partition"), "{error}");
    }

    #[test]
    fn lz4hc_index_wrong_codec_metadata_fails_closed() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path().join("wrong-index-codec.ht");
        make_lz4hc_fixture(&table);
        set_index_compression(&table.join("rows/metadata.json.gz"), "ZstdBlockBufferSpec");

        let source = HailTableSource::new(table.to_str().unwrap()).unwrap();
        let error = IndexReader::new(
            table.join("index/part-0.idx"),
            source.rvd_spec().index_spec.as_ref().unwrap(),
        )
        .err()
        .expect("historical version with Zstd metadata must fail")
        .to_string();
        assert!(
            error.contains("invalid Hail index version/codec pairing"),
            "{error}"
        );
        assert!(error.contains("1.1.0"), "{error}");
        assert!(error.contains("requires LZ4HC"), "{error}");
    }

    #[test]
    fn lz4hc_index_corrupt_block_length_fails_closed() {
        let temp = tempfile::tempdir().unwrap();
        let table = temp.path().join("corrupt-index.ht");
        make_lz4hc_fixture(&table);
        let index_path = table.join("index/part-0.idx/index");
        let mut index = std::fs::read(&index_path).unwrap();
        index[4..8].copy_from_slice(&1_000_000i32.to_le_bytes());
        std::fs::write(index_path, index).unwrap();

        let source = HailTableSource::new(table.to_str().unwrap()).unwrap();
        let error = IndexReader::new(
            table.join("index/part-0.idx"),
            source.rvd_spec().index_spec.as_ref().unwrap(),
        )
        .err()
        .expect("corrupt synthetic historical index must fail")
        .to_string();
        assert!(error.contains("exceeds codec blockSize"), "{error}");
    }

    #[test]
    fn unsupported_index_version_and_codec_name_fail_closed() {
        let temp = tempfile::tempdir().unwrap();
        let version_table = temp.path().join("wrong-index-version.ht");
        copy_tree(
            std::path::Path::new("tests/fixtures/tiny-keyed.ht"),
            &version_table,
        );
        update_gzipped_json(
            &version_table.join("index/part-0.idx/metadata.json.gz"),
            |value| value["fileVersion"] = serde_json::json!(66_049),
        );
        let source = HailTableSource::new(version_table.to_str().unwrap()).unwrap();
        let error = source.lookup(&first_fixture_key()).unwrap_err().to_string();
        assert!(
            error.contains("unsupported Hail index fileVersion"),
            "{error}"
        );

        let codec_table = temp.path().join("wrong-index-codec-name.ht");
        copy_tree(
            std::path::Path::new("tests/fixtures/tiny-keyed.ht"),
            &codec_table,
        );
        update_gzipped_json(&codec_table.join("rows/metadata.json.gz"), |value| {
            value["_indexSpec"]["_leafCodec"]["name"] = serde_json::json!("UnknownCodecSpec");
        });
        let source = HailTableSource::new(codec_table.to_str().unwrap()).unwrap();
        let error = source.lookup(&first_fixture_key()).unwrap_err().to_string();
        assert!(error.contains("expected TypedCodecSpec"), "{error}");
    }
}
