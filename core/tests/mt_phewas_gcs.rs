//! Opt-in integration test against the real AoU META genome MatrixTable.
//!
//! Requires GCS read access (gcloud application-default credentials). Reads a
//! few MB of metadata plus a handful of index/entries range requests; egress
//! cost is negligible. Run with:
//!
//! ```bash
//! cargo test -p genohype-core --features genomic --test mt_phewas_gcs -- --ignored --nocapture
//! ```
//!
//! Override the MatrixTable with `GENOHYPE_MT_TEST_URL`.
#![cfg(feature = "genomic")]

use genohype_core::genomic::{HailClient, VariantPhewas};
use genohype_core::matrix_table::MatrixTableSource;
use std::time::Instant;

const DEFAULT_MT: &str = "gs://aou_results/414k/mt_results/META_genome_variant.mt";

fn mt_url() -> String {
    std::env::var("GENOHYPE_MT_TEST_URL").unwrap_or_else(|_| DEFAULT_MT.to_string())
}

fn pvalue(v: &VariantPhewas, phenoname: &str) -> f64 {
    v.entries
        .iter()
        .find(|e| e.phenoname == phenoname)
        .unwrap_or_else(|| panic!("{phenoname} missing"))
        .pvalue_raw
}

#[test]
#[ignore = "requires GCS read access (set GENOHYPE_MT_TEST_URL to override)"]
fn meta_genome_variant_phewas() {
    let url = mt_url();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let client = HailClient::new(4);

    runtime.block_on(async {
        let t = Instant::now();
        client.open_matrix_table(&url).await.unwrap();
        eprintln!("open (metadata + cols): {:?}", t.elapsed());

        // chr11:1219991 G>T — cold lookup (index + entries).
        let t = Instant::now();
        let v = client
            .query_variant_phewas(&url, "chr11", 1_219_991, "G", "T")
            .await
            .unwrap()
            .expect("chr11-1219991-G-T present");
        eprintln!(
            "cold chr11:1219991 G>T: {:?} ({} entries with Pvalue)",
            t.elapsed(),
            v.entries.len()
        );
        assert_eq!(v.n_cols, 3600);
        assert_eq!(v.entries.len(), 3600);
        assert!((pvalue(&v, "1740555") - -0.5605).abs() < 5e-4);
        assert!((pvalue(&v, "1740599") - -4.4735).abs() < 5e-4);
        // Pvalue is ln p and stays raw.
        assert!(v.entries.iter().all(|e| e.pvalue_raw <= 0.0));

        // chr1:907928 G>C — cold partition.
        let t = Instant::now();
        let v = client
            .query_variant_phewas(&url, "chr1", 907_928, "G", "C")
            .await
            .unwrap()
            .expect("chr1-907928-G-C present");
        eprintln!("cold chr1:907928 G>C: {:?}", t.elapsed());
        assert_eq!(v.n_cols, 3600);
        assert_eq!(v.entries.len(), 2744);
        assert_eq!(v.entries[0].pvalue_raw, -0.7108261221882052);

        // Warm: repeat, then a different variant in the same partition.
        let t = Instant::now();
        client
            .query_variant_phewas(&url, "chr1", 907_928, "G", "C")
            .await
            .unwrap()
            .unwrap();
        eprintln!("warm repeat chr1:907928 G>C: {:?}", t.elapsed());

        // Absent variant in a cached partition: no data read.
        let t = Instant::now();
        assert!(client
            .query_variant_phewas(&url, "chr1", 907_928, "G", "GATTACA")
            .await
            .unwrap()
            .is_none());
        eprintln!("warm miss chr1:907928 G>GATTACA: {:?}", t.elapsed());
    });

    // Same-partition neighbour and a fresh partition, via the source directly.
    let mt = MatrixTableSource::open(&url, None).unwrap();
    let key = MatrixTableSource::variant_key("chr1", 907_928, &["G", "C"]);
    let partition = mt.partitions_for_key(&key).unwrap()[0];
    let t = Instant::now();
    mt.lookup_entries(&key).unwrap().unwrap();
    eprintln!(
        "source cold chr1:907928 (partition {partition}): {:?}",
        t.elapsed()
    );
    let keys = mt.partition_keys(partition).unwrap();
    let neighbour = &keys[keys.len() / 3];
    let t = Instant::now();
    let entries = mt.lookup_entries(neighbour).unwrap().unwrap();
    let warm_same = t.elapsed();
    eprintln!(
        "source warm, different variant same partition: {warm_same:?} ({} entries)",
        entries.len()
    );
    assert_eq!(entries.len(), 3600);
    assert!(
        warm_same.as_secs_f64() < 1.0,
        "warm lookup took {warm_same:?}"
    );
    let last = &keys[keys.len() - 1];
    let t = Instant::now();
    mt.lookup_entries(last).unwrap().unwrap();
    eprintln!(
        "source warm, last row of partition (to EOF): {:?}",
        t.elapsed()
    );

    let other = MatrixTableSource::variant_key("chr8", 56_461_786, &["A", "C"]);
    let t = Instant::now();
    let found = mt.lookup_entries(&other).unwrap();
    eprintln!(
        "source cold partition chr8:56461786 A>C: {:?} (found={})",
        t.elapsed(),
        found.is_some()
    );
    assert!(found.is_some());
}
