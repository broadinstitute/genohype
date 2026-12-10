//! Typed variant PheWAS reads from variant-major Hail MatrixTables.
//!
//! Field names are read tolerantly so both the META schema
//! (`hq_exp_AC, BETA, SE, Pvalue, Q, Pvalue_het, N, N_pops, AF_Allele2,
//! AF_Cases, AF_Controls`) and the per-ancestry SAIGE schema (`AC_Allele2,
//! AF_case, AF_ctrl, p.value.NA, Is.SPA, ...`) decode.
//!
//! `Pvalue` is returned **raw**. Its scale differs between datasets (META
//! stores ln p, SAIGE MTs store linear p) and is never inferred here; callers
//! choose [`neg_log10_from_ln`] or [`neg_log10_from_linear`] per dataset.

use crate::codec::EncodedValue;
use crate::genomic::extract::{as_f64, as_i32, as_string, get_field_any};
use crate::matrix_table::MatrixTableSource;
use crate::metadata::CacheOptions;
use crate::{HailError, Result};
use std::sync::Arc;

/// `-log10(p)` from a natural-log p-value (`ln p`).
pub fn neg_log10_from_ln(ln_p: f64) -> f64 {
    -ln_p / std::f64::consts::LN_10
}

/// `-log10(p)` from a linear p-value.
pub fn neg_log10_from_linear(p: f64) -> f64 {
    -p.log10()
}

const PVALUE: &[&str] = &["Pvalue", "pvalue", "PVALUE", "p_value"];

fn get_bool(value: &EncodedValue, names: &[&str]) -> Option<bool> {
    match get_field_any(value, names)? {
        EncodedValue::Boolean(b) => Some(*b),
        _ => None,
    }
}

fn get_f64(value: &EncodedValue, names: &[&str]) -> Option<f64> {
    get_field_any(value, names).and_then(as_f64)
}

fn get_i32(value: &EncodedValue, names: &[&str]) -> Option<i32> {
    get_field_any(value, names).and_then(as_i32)
}

/// Numeric field that may be stored as an integer or a float.
fn get_number(value: &EncodedValue, names: &[&str]) -> Option<f64> {
    match get_field_any(value, names)? {
        EncodedValue::Float64(f) => Some(*f),
        EncodedValue::Float32(f) => Some(*f as f64),
        EncodedValue::Int32(i) => Some(*i as f64),
        EncodedValue::Int64(i) => Some(*i as f64),
        _ => None,
    }
}

/// One phenotype's association result for a variant.
#[derive(Debug, Clone, PartialEq)]
pub struct PhewasEntry {
    pub phenoname: String,
    /// From the column struct (META includes a `random_phenotype` category).
    pub category: Option<String>,
    /// From the column struct.
    pub hq_pheno: Option<bool>,
    /// Pvalue exactly as stored (META: natural log of p). Never converted.
    pub pvalue_raw: f64,
    pub beta: Option<f64>,
    pub se: Option<f64>,
    pub n: Option<i32>,
    pub n_pops: Option<i32>,
    pub af_allele2: Option<f64>,
    pub af_cases: Option<f64>,
    pub af_controls: Option<f64>,
    pub ac_allele2: Option<f64>,
    /// `hq_exp_AC` — a nullable boolean in both META and SAIGE MTs.
    pub hq_exp_ac: Option<bool>,
    pub pvalue_het: Option<f64>,
    pub q: Option<f64>,
    pub is_spa: Option<bool>,
}

impl PhewasEntry {
    /// Build from one entries-array element. Returns `None` for a missing
    /// element or an element without a numeric `Pvalue`.
    pub fn from_encoded(
        phenoname: &str,
        category: Option<String>,
        hq_pheno: Option<bool>,
        entry: &EncodedValue,
    ) -> Option<Self> {
        if !matches!(entry, EncodedValue::Struct(_)) {
            return None;
        }
        let pvalue_raw = get_f64(entry, PVALUE)?;
        Some(Self {
            phenoname: phenoname.to_string(),
            category,
            hq_pheno,
            pvalue_raw,
            beta: get_f64(entry, &["BETA", "beta", "Beta"]),
            se: get_f64(entry, &["SE", "se", "Se"]),
            n: get_i32(entry, &["N", "n"]),
            n_pops: get_i32(entry, &["N_pops", "n_pops"]),
            af_allele2: get_f64(entry, &["AF_Allele2", "af_allele2", "AF", "af"]),
            af_cases: get_f64(entry, &["AF_Cases", "AF_case", "af_cases", "af_case"]),
            af_controls: get_f64(entry, &["AF_Controls", "AF_ctrl", "af_controls", "af_ctrl"]),
            ac_allele2: get_number(entry, &["AC_Allele2", "ac_allele2"]),
            hq_exp_ac: get_bool(entry, &["hq_exp_AC", "hq_exp_ac"]),
            pvalue_het: get_f64(entry, &["Pvalue_het", "pvalue_het"]),
            q: get_f64(entry, &["Q", "q"]),
            is_spa: get_bool(entry, &["Is.SPA", "is_spa", "Is_SPA"]),
        })
    }
}

/// All phenotype results for one variant.
#[derive(Debug, Clone, PartialEq)]
pub struct VariantPhewas {
    pub contig: String,
    pub position: i32,
    pub ref_allele: String,
    pub alt_allele: String,
    /// Number of columns (phenotypes) in the MatrixTable.
    pub n_cols: usize,
    /// Only present entries that have a Pvalue, in column order.
    pub entries: Vec<PhewasEntry>,
}

/// Column metadata needed to label entries.
#[derive(Debug, Clone, PartialEq)]
pub struct PhewasCol {
    pub phenoname: String,
    pub category: Option<String>,
    pub hq_pheno: Option<bool>,
}

impl PhewasCol {
    fn from_encoded(index: usize, col: &EncodedValue) -> Result<Self> {
        let phenoname = get_field_any(col, &["phenoname", "pheno", "phenotype"])
            .and_then(as_string)
            .ok_or_else(|| {
                HailError::InvalidFormat(format!("MatrixTable column {index} has no phenoname"))
            })?;
        Ok(Self {
            phenoname,
            category: get_field_any(col, &["category"]).and_then(as_string),
            hq_pheno: get_bool(col, &["hq_pheno"]),
        })
    }
}

/// A PheWAS MatrixTable: source plus decoded column labels.
#[derive(Debug)]
pub struct MatrixTablePhewas {
    source: MatrixTableSource,
    cols: Arc<Vec<PhewasCol>>,
}

impl MatrixTablePhewas {
    /// Open the MatrixTable, read its columns and check the entry schema has
    /// a `Pvalue` field (fails closed otherwise).
    pub fn open(path: &str) -> Result<Self> {
        Self::open_with_cache(path, None)
    }

    pub fn open_with_cache(path: &str, cache_opts: Option<CacheOptions>) -> Result<Self> {
        let source = MatrixTableSource::open(path, cache_opts)?;
        let has_pvalue = match source.entry_type() {
            crate::codec::EncodedType::EBaseStruct { fields, .. } => fields
                .iter()
                .any(|f| PVALUE.iter().any(|name| f.name == *name)),
            _ => false,
        };
        if !has_pvalue {
            return Err(HailError::InvalidFormat(format!(
                "MatrixTable {path} entries have no Pvalue field"
            )));
        }
        let cols = source
            .cols()?
            .iter()
            .enumerate()
            .map(|(i, col)| PhewasCol::from_encoded(i, col))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            source,
            cols: Arc::new(cols),
        })
    }

    pub fn source(&self) -> &MatrixTableSource {
        &self.source
    }

    pub fn cols(&self) -> &[PhewasCol] {
        &self.cols
    }

    /// Read one variant's row. `Ok(None)` when the variant is not in the MT.
    pub fn query_variant(
        &self,
        contig: &str,
        position: i32,
        ref_allele: &str,
        alt_allele: &str,
    ) -> Result<Option<VariantPhewas>> {
        let key = MatrixTableSource::variant_key(contig, position, &[ref_allele, alt_allele]);
        let Some(entries) = self.source.lookup_entries(&key)? else {
            return Ok(None);
        };
        if entries.len() != self.cols.len() {
            return Err(HailError::InvalidFormat(format!(
                "entries array has {} elements for {} columns",
                entries.len(),
                self.cols.len()
            )));
        }
        let entries = self
            .cols
            .iter()
            .zip(entries.iter())
            .filter_map(|(col, entry)| {
                PhewasEntry::from_encoded(&col.phenoname, col.category.clone(), col.hq_pheno, entry)
            })
            .collect();
        Ok(Some(VariantPhewas {
            contig: contig.to_string(),
            position,
            ref_allele: ref_allele.to_string(),
            alt_allele: alt_allele.to_string(),
            n_cols: self.cols.len(),
            entries,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(fields: Vec<(&str, EncodedValue)>) -> EncodedValue {
        EncodedValue::Struct(
            fields
                .into_iter()
                .map(|(n, v)| (n.to_string(), v))
                .collect(),
        )
    }

    #[test]
    fn meta_entry_names() {
        let entry = s(vec![
            ("hq_exp_AC", EncodedValue::Boolean(true)),
            ("BETA", EncodedValue::Float64(0.1)),
            ("SE", EncodedValue::Float64(0.01)),
            ("Pvalue", EncodedValue::Float64(-0.5605)),
            ("Q", EncodedValue::Float64(1.5)),
            ("Pvalue_het", EncodedValue::Float64(0.3)),
            ("N", EncodedValue::Int32(1000)),
            ("N_pops", EncodedValue::Int32(6)),
            ("AF_Allele2", EncodedValue::Float64(0.01)),
            ("AF_Cases", EncodedValue::Float64(0.02)),
            ("AF_Controls", EncodedValue::Float64(0.005)),
        ]);
        let e =
            PhewasEntry::from_encoded("1740555", Some("lab".into()), Some(true), &entry).unwrap();
        assert_eq!(e.pvalue_raw, -0.5605);
        assert_eq!(e.beta, Some(0.1));
        assert_eq!(e.se, Some(0.01));
        assert_eq!(e.q, Some(1.5));
        assert_eq!(e.pvalue_het, Some(0.3));
        assert_eq!(e.n, Some(1000));
        assert_eq!(e.n_pops, Some(6));
        assert_eq!(e.af_allele2, Some(0.01));
        assert_eq!(e.af_cases, Some(0.02));
        assert_eq!(e.af_controls, Some(0.005));
        assert_eq!(e.hq_exp_ac, Some(true));
        assert_eq!(e.ac_allele2, None);
        assert_eq!(e.is_spa, None);
        assert_eq!(e.category.as_deref(), Some("lab"));
        assert_eq!(e.hq_pheno, Some(true));
    }

    #[test]
    fn saige_entry_names() {
        let entry = s(vec![
            ("AC_Allele2", EncodedValue::Int32(17)),
            ("AF_Allele2", EncodedValue::Float64(0.01)),
            ("MissingRate", EncodedValue::Float64(0.0)),
            ("BETA", EncodedValue::Float64(0.2)),
            ("SE", EncodedValue::Float64(0.05)),
            ("var", EncodedValue::Float64(1.0)),
            ("p.value.NA", EncodedValue::Float64(0.5)),
            ("Is.SPA", EncodedValue::Boolean(true)),
            ("AF_case", EncodedValue::Float64(0.03)),
            ("AF_ctrl", EncodedValue::Float64(0.004)),
            ("Pvalue", EncodedValue::Float64(0.476)),
            ("hq_exp_AC", EncodedValue::Null),
        ]);
        let e = PhewasEntry::from_encoded("x", None, None, &entry).unwrap();
        // Linear p stays raw: no conversion, no sign-based inference.
        assert_eq!(e.pvalue_raw, 0.476);
        assert_eq!(e.ac_allele2, Some(17.0));
        assert_eq!(e.af_cases, Some(0.03));
        assert_eq!(e.af_controls, Some(0.004));
        assert_eq!(e.is_spa, Some(true));
        assert_eq!(e.hq_exp_ac, None);
        assert_eq!(e.n, None);
    }

    #[test]
    fn missing_element_or_pvalue_is_skipped() {
        assert!(PhewasEntry::from_encoded("x", None, None, &EncodedValue::Null).is_none());
        let no_p = s(vec![
            ("BETA", EncodedValue::Float64(0.2)),
            ("Pvalue", EncodedValue::Null),
        ]);
        assert!(PhewasEntry::from_encoded("x", None, None, &no_p).is_none());
    }

    #[test]
    fn p_value_scale_helpers() {
        assert!((neg_log10_from_ln((1e-8f64).ln()) - 8.0).abs() < 1e-12);
        assert!((neg_log10_from_linear(1e-8) - 8.0).abs() < 1e-12);
        assert!((neg_log10_from_ln(-0.5605) - 0.24342).abs() < 1e-4);
    }

    #[test]
    fn fixture_meta_query_variant() {
        let mt = MatrixTablePhewas::open("tests/fixtures/tiny-phewas.mt").unwrap();
        let names: Vec<_> = mt.cols().iter().map(|c| c.phenoname.as_str()).collect();
        assert_eq!(names, ["pheno_a", "pheno_b", "pheno_c", "pheno_d"]);
        assert_eq!(mt.cols()[2].category.as_deref(), Some("random_phenotype"));
        assert_eq!(mt.cols()[3].hq_pheno, Some(false));

        // Row 2 (chr1:300 C>A): pheno_b has a missing Pvalue.
        let v = mt.query_variant("chr1", 300, "C", "A").unwrap().unwrap();
        assert_eq!(v.n_cols, 4);
        let got: Vec<_> = v.entries.iter().map(|e| e.phenoname.as_str()).collect();
        assert_eq!(got, ["pheno_a", "pheno_c", "pheno_d"]);
        let a = &v.entries[0];
        assert!((a.pvalue_raw - (10f64.powf(-3.0)).ln()).abs() < 1e-9);
        assert_eq!(a.n, Some(1020));
        assert_eq!(a.hq_exp_ac, Some(true));
        assert_eq!(v.entries[2].hq_pheno, Some(false));

        // Row 5 (chr2:50, contig-spanning partition): entries 0 and 3 missing.
        let v = mt.query_variant("chr2", 50, "A", "G").unwrap().unwrap();
        let got: Vec<_> = v.entries.iter().map(|e| e.phenoname.as_str()).collect();
        assert_eq!(got, ["pheno_b", "pheno_c"]);

        assert!(mt.query_variant("chr2", 110, "A", "G").unwrap().is_none());
        assert!(mt.query_variant("chr1", 300, "C", "T").unwrap().is_none());
    }

    #[test]
    fn fixture_saige_query_variant() {
        let mt = MatrixTablePhewas::open("tests/fixtures/tiny-phewas-saige.mt").unwrap();
        let v = mt.query_variant("chr1", 100, "A", "C").unwrap().unwrap();
        assert_eq!(v.entries.len(), 4);
        let b = &v.entries[1];
        assert!((b.pvalue_raw - 10f64.powf(-1.25)).abs() < 1e-12);
        assert_eq!(b.ac_allele2, Some(1.0));
        assert_eq!(b.is_spa, Some(true));
        assert_eq!(b.af_cases, Some(0.003));
        assert_eq!(b.hq_exp_ac, Some(true));
        // Row 2 col 1 has a missing Pvalue -> dropped.
        let v = mt.query_variant("chr1", 300, "C", "A").unwrap().unwrap();
        assert_eq!(v.entries.len(), 3);
    }
}
