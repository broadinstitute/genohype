use crate::error::{HailError, Result};
use crate::genomic::{LocusTable, MatrixTablePhewas, VariantAssociation, VariantPhewas};
use lru::LruCache;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::sync::{OnceCell, RwLock};

/// Maximum number of open PheWAS MatrixTables kept per client.
const MT_CACHE_CAPACITY: usize = 16;

type MtCell = Arc<OnceCell<Arc<MatrixTablePhewas>>>;

fn join_error(error: tokio::task::JoinError) -> HailError {
    HailError::InvalidFormat(format!("blocking Hail task failed: {error}"))
}

/// Thread-safe async client for querying multiple Hail Tables
pub struct HailClient {
    tables: RwLock<LruCache<String, Arc<LocusTable>>>,
    /// One init cell per MatrixTable path: concurrent first requests share a
    /// single open (no thundering herd); a failed open leaves the cell empty
    /// so the next request retries.
    mts: std::sync::Mutex<LruCache<String, MtCell>>,
}

impl HailClient {
    pub fn new(cache_capacity: usize) -> Self {
        Self {
            tables: RwLock::new(LruCache::new(NonZeroUsize::new(cache_capacity).unwrap())),
            mts: std::sync::Mutex::new(LruCache::new(
                NonZeroUsize::new(MT_CACHE_CAPACITY).unwrap(),
            )),
        }
    }

    async fn get_or_open_mt(&self, mt_path: &str) -> Result<Arc<MatrixTablePhewas>> {
        let cell = {
            let mut mts = self.mts.lock().unwrap_or_else(|e| e.into_inner());
            mts.get_or_insert(mt_path.to_string(), || Arc::new(OnceCell::new()))
                .clone()
        };
        cell.get_or_try_init(|| async {
            let path = mt_path.to_string();
            let mt = tokio::task::spawn_blocking(move || MatrixTablePhewas::open(&path))
                .await
                .map_err(join_error)??;
            Ok::<_, HailError>(Arc::new(mt))
        })
        .await
        .cloned()
    }

    /// Open (and cache) a PheWAS MatrixTable ahead of time, e.g. at server
    /// startup. Shares the single-flight open with
    /// [`query_variant_phewas`](Self::query_variant_phewas).
    pub async fn open_matrix_table(&self, mt_path: &str) -> Result<()> {
        self.get_or_open_mt(mt_path).await.map(|_| ())
    }

    /// Every phenotype's result for one variant from a variant-major
    /// MatrixTable. `Ok(None)` means the variant is not in the MatrixTable.
    /// `Pvalue` is returned raw (see [`crate::genomic::PhewasEntry`]).
    pub async fn query_variant_phewas(
        &self,
        mt_path: &str,
        contig: &str,
        pos: i32,
        ref_allele: &str,
        alt_allele: &str,
    ) -> Result<Option<VariantPhewas>> {
        let mt = self.get_or_open_mt(mt_path).await?;
        let contig = contig.to_string();
        let ref_allele = ref_allele.to_string();
        let alt_allele = alt_allele.to_string();
        tokio::task::spawn_blocking(move || {
            mt.query_variant(&contig, pos, &ref_allele, &alt_allele)
        })
        .await
        .map_err(join_error)?
    }

    async fn get_or_open(&self, path: &str) -> Result<Arc<LocusTable>> {
        {
            let mut cache = self.tables.write().await;
            if let Some(table) = cache.get(path) {
                return Ok(Arc::clone(table));
            }
        }

        let path_owned = path.to_string();
        let table = tokio::task::spawn_blocking(move || LocusTable::open(&path_owned))
            .await
            .unwrap()?;

        let table = Arc::new(table);

        {
            let mut cache = self.tables.write().await;
            cache.put(path.to_string(), Arc::clone(&table));
        }

        Ok(table)
    }

    pub async fn query_interval_typed(
        &self,
        table_path: &str,
        contig: &str,
        start: i32,
        end: i32,
    ) -> Result<Vec<VariantAssociation>> {
        let table = self.get_or_open(table_path).await?;
        let contig_owned = contig.to_string();

        let rows =
            tokio::task::spawn_blocking(move || table.query_interval(&contig_owned, start, end))
                .await
                .unwrap()?;

        Ok(rows
            .iter()
            .filter_map(VariantAssociation::from_encoded)
            .collect())
    }

    pub async fn query_variant_typed(
        &self,
        table_path: &str,
        contig: &str,
        position: i32,
        ref_allele: Option<&str>,
        alt_allele: Option<&str>,
    ) -> Result<Vec<VariantAssociation>> {
        let table = self.get_or_open(table_path).await?;
        let contig_owned = contig.to_string();
        let ref_owned = ref_allele.map(String::from);
        let alt_owned = alt_allele.map(String::from);

        let rows = tokio::task::spawn_blocking(move || {
            table.query_variant(
                &contig_owned,
                position,
                ref_owned.as_deref(),
                alt_owned.as_deref(),
            )
        })
        .await
        .unwrap()?;

        Ok(rows
            .iter()
            .filter_map(VariantAssociation::from_encoded)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &str = "tests/fixtures/tiny-phewas.mt";

    #[test]
    fn query_variant_phewas_single_flight_open_and_lookup() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let client = Arc::new(HailClient::new(4));
        runtime.block_on(async {
            let opens: Vec<_> = (0..8)
                .map(|_| {
                    let client = Arc::clone(&client);
                    tokio::spawn(async move { client.get_or_open_mt(FIXTURE).await.unwrap() })
                })
                .collect();
            let mut mts = Vec::new();
            for open in opens {
                mts.push(open.await.unwrap());
            }
            assert!(mts.iter().all(|mt| Arc::ptr_eq(mt, &mts[0])));
            client.open_matrix_table(FIXTURE).await.unwrap();

            let v = client
                .query_variant_phewas(FIXTURE, "chr1", 100, "A", "C")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(v.n_cols, 4);
            assert_eq!(v.entries.len(), 4);
            assert!(client
                .query_variant_phewas(FIXTURE, "chr2", 110, "A", "G")
                .await
                .unwrap()
                .is_none());
            assert!(client
                .open_matrix_table("tests/fixtures/does-not-exist.mt")
                .await
                .is_err());
        });
    }
}
