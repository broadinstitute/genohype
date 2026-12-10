#!/usr/bin/env python3
"""Regenerate the tiny PheWAS MatrixTables used by Rust tests.

This provenance script is not part of the normal build or test path. To run it
without adding a persistent Python environment to the repository, use:

    uv run --python 3.12 --with hail python core/tests/fixtures/generate_tiny_phewas_mt.py

The checked-in fixtures were generated with Hail 0.2.128 -- the version that
wrote the production AoU MatrixTables -- because newer Hail (e.g. 0.2.140)
writes entries with ``EArray2``/``EVarint`` encodings and a different index
layout that genohype does not decode. To reproduce exactly, run inside the
matching docker image from the repository root:

    docker run --rm -v "$PWD":/repo -w /repo hailgenetics/hail:0.2.128 \
        python3 core/tests/fixtures/generate_tiny_phewas_mt.py

Two MatrixTables are written next to this script:

``tiny-phewas.mt`` -- mimics the AoU META variant MTs:
  * row key ``[locus, alleles]`` (GRCh38), one small row field ``rsid``;
  * col key ``phenoname`` with ``category`` and ``hq_pheno`` (one
    ``random_phenotype`` column, one ``hq_pheno = false`` column);
  * META entry fields ``hq_exp_AC, BETA, SE, Pvalue, Q, Pvalue_het, N, N_pops,
    AF_Allele2, AF_Cases, AF_Controls`` where ``Pvalue`` is the natural log of p;
  * some missing entries and one entry whose ``Pvalue`` is missing;
  * four partitions written through explicit read intervals:
      0: [chr1:1,      chr1:250)    -> 2 rows
      1: [chr1:250,    chr2:100)    -> 4 rows, spans chr1 -> chr2
      2: [chr2:100,    chr2:120)    -> EMPTY
      3: [chr2:120,    chr2:100000) -> 2 rows

``tiny-phewas-saige.mt`` -- mimics the per-ancestry SAIGE MTs (nullable
elements, ``AC_Allele2, AF_case, AF_ctrl, p.value.NA, Is.SPA, ...``; Pvalue is a
linear p-value), single partition.

Part names are normalised to ``part-<i>`` consistently across rows, entries and
the shared index, ``_partFiles`` is rewritten in every component metadata file,
JSON is canonicalised with gzip mtime 0, and ``.crc``/``_SUCCESS`` files are
dropped so regeneration is byte-for-byte reproducible.
"""

import gzip
import json
import math
import shutil
import tempfile
from pathlib import Path

import hail as hl


REPO_ROOT = Path(__file__).resolve().parents[3]
FIXTURES = Path(__file__).resolve().parent
META_OUTPUT = FIXTURES / "tiny-phewas.mt"
SAIGE_OUTPUT = FIXTURES / "tiny-phewas-saige.mt"

ROWS = [
    ("chr1", 100, ["A", "C"], "rs100"),
    ("chr1", 200, ["G", "T"], "rs200"),
    ("chr1", 300, ["C", "A"], "rs300a"),
    ("chr1", 300, ["C", "G"], "rs300b"),
    ("chr1", 400, ["T", "C"], "rs400"),
    ("chr2", 50, ["A", "G"], "rs2_50"),
    ("chr2", 150, ["C", "T"], "rs2_150"),
    ("chr2", 250, ["G", "A"], "rs2_250"),
]

COLS = [
    ("pheno_a", "physical_measurement", True),
    ("pheno_b", "lab_measurement", True),
    ("pheno_c", "random_phenotype", True),
    ("pheno_d", "onset", False),
]

# (row index, col index) pairs whose entries are filtered (missing).
MISSING_ENTRIES = {(1, 2), (5, 0), (5, 3), (7, 1)}
# (row index, col index) whose Pvalue field is missing but the entry is present.
MISSING_PVALUE = {(2, 1)}

INTERVALS = [
    ("chr1", 1, "chr1", 250),
    ("chr1", 250, "chr2", 100),
    ("chr2", 100, "chr2", 120),
    ("chr2", 120, "chr2", 100000),
]


def p_value(r: int, c: int) -> float:
    """Deterministic, distinct p-values in (0, 1)."""
    return 10.0 ** (-(1 + r + 0.25 * c))


def meta_entry(r: int, c: int):
    if (r, c) in MISSING_ENTRIES:
        return None
    pvalue = None if (r, c) in MISSING_PVALUE else math.log(p_value(r, c))
    return hl.Struct(
        hq_exp_AC=(r + c) % 2 == 0,
        BETA=0.01 * (r + 1) * (1 if c % 2 == 0 else -1),
        SE=0.001 * (c + 1),
        Pvalue=pvalue,
        Q=0.5 + r,
        Pvalue_het=0.1 * (c + 1),
        N=1000 + 10 * r + c,
        N_pops=1 + c,
        AF_Allele2=0.001 * (r + 1),
        AF_Cases=0.002 * (r + 1),
        AF_Controls=0.0005 * (r + 1),
    )


def saige_entry(r: int, c: int):
    if (r, c) in MISSING_ENTRIES:
        return None
    return hl.Struct(
        AC_Allele2=10 * r + c,
        AF_Allele2=0.001 * (r + 1),
        MissingRate=0.0,
        BETA=0.02 * (r + 1),
        SE=0.002 * (c + 1),
        var=1.5,
        **{"p.value.NA": p_value(r, c)},
        **{"Is.SPA": c % 2 == 1},
        AF_case=0.003 * (r + 1),
        AF_ctrl=0.0007 * (r + 1),
        Pvalue=None if (r, c) in MISSING_PVALUE else p_value(r, c),
        hq_exp_AC=r % 2 == 0,
    )


def build_mt(entry_fn, entry_type):
    rows_lit = hl.literal(
        [
            hl.Struct(contig=contig, position=pos, alleles=alleles, rsid=rsid)
            for contig, pos, alleles, rsid in ROWS
        ]
    )
    cols_lit = hl.literal(
        [hl.Struct(phenoname=n, category=cat, hq_pheno=hq) for n, cat, hq in COLS]
    )
    entries_lit = hl.literal(
        [[entry_fn(r, c) for c in range(len(COLS))] for r in range(len(ROWS))],
        dtype=hl.tarray(hl.tarray(entry_type)),
    )

    mt = hl.utils.range_matrix_table(len(ROWS), len(COLS), n_partitions=1)
    row = rows_lit[mt.row_idx]
    mt = mt.annotate_rows(
        locus=hl.locus(row.contig, row.position, reference_genome="GRCh38"),
        alleles=row.alleles,
        rsid=row.rsid,
    )
    col = cols_lit[mt.col_idx]
    mt = mt.annotate_cols(phenoname=col.phenoname, category=col.category, hq_pheno=col.hq_pheno)
    mt = mt.annotate_entries(e=entries_lit[mt.row_idx][mt.col_idx])
    mt = mt.filter_entries(hl.is_defined(mt.e))
    mt = mt.select_entries(**{name: mt.e[name] for name in entry_type.fields})
    mt = mt.key_rows_by("locus", "alleles").key_cols_by("phenoname")
    mt = mt.select_rows("rsid").select_cols("category", "hq_pheno")
    return mt


def write_partitioned(mt, output: Path, intervals) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        staging = str(Path(tmp) / "staging.mt")
        mt.write(staging, overwrite=True)
        if output.exists():
            shutil.rmtree(output)
        if intervals is None:
            hl.read_matrix_table(staging).write(str(output), overwrite=True)
        else:
            read_intervals = [
                hl.Interval(
                    hl.Struct(locus=hl.Locus(c0, p0, "GRCh38")),
                    hl.Struct(locus=hl.Locus(c1, p1, "GRCh38")),
                    includes_start=True,
                    includes_end=False,
                )
                for c0, p0, c1, p1 in intervals
            ]
            hl.read_matrix_table(
                staging, _intervals=read_intervals, _filter_intervals=False
            ).write(str(output), overwrite=True)


def read_json_gz(path: Path):
    with gzip.open(path, "rt") as f:
        return json.load(f)


def write_json_gz(path: Path, value) -> None:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    with path.open("wb") as raw_file:
        with gzip.GzipFile(fileobj=raw_file, mode="wb", mtime=0) as gzip_file:
            gzip_file.write(encoded)


def normalise(output: Path) -> None:
    rows_meta_path = output / "rows" / "rows" / "metadata.json.gz"
    entries_meta_path = output / "entries" / "rows" / "metadata.json.gz"
    rows_meta = read_json_gz(rows_meta_path)
    entries_meta = read_json_gz(entries_meta_path)
    assert rows_meta["_partFiles"] == entries_meta["_partFiles"], "rows/entries parts differ"

    # Rows, entries and the shared index use the same part names.
    rename = {old: f"part-{i}" for i, old in enumerate(rows_meta["_partFiles"])}
    for component in ("rows", "entries"):
        parts = output / component / "rows" / "parts"
        for old, new in rename.items():
            (parts / old).rename(parts / new)
    index_dir = output / "index"
    for old, new in rename.items():
        (index_dir / f"{old}.idx").rename(index_dir / f"{new}.idx")
    rows_meta["_partFiles"] = [rename[p] for p in rows_meta["_partFiles"]]
    entries_meta["_partFiles"] = [rename[p] for p in entries_meta["_partFiles"]]

    rewritten = {rows_meta_path: rows_meta, entries_meta_path: entries_meta}

    # Cols and globals have their own single-part files.
    for component in ("cols", "globals"):
        meta_path = output / component / "rows" / "metadata.json.gz"
        meta = read_json_gz(meta_path)
        parts = output / component / "rows" / "parts"
        local = {old: f"part-{i}" for i, old in enumerate(meta["_partFiles"])}
        for old, new in local.items():
            (parts / old).rename(parts / new)
        meta["_partFiles"] = [local[p] for p in meta["_partFiles"]]
        rewritten[meta_path] = meta

    for metadata_path in output.rglob("*.json.gz"):
        metadata = rewritten.get(metadata_path)
        if metadata is None:
            metadata = read_json_gz(metadata_path)
        write_json_gz(metadata_path, metadata)

    for checksum in output.rglob("*.crc"):
        checksum.unlink()
    for marker in output.rglob("_SUCCESS"):
        marker.unlink()
    for readme in output.rglob("README.txt"):
        readme.unlink()


def main() -> None:
    hl.init(master="local[1]", quiet=True, log="/tmp/genohype-hail-phewas-fixture.log")

    meta_entry_type = hl.tstruct(
        hq_exp_AC=hl.tbool,
        BETA=hl.tfloat64,
        SE=hl.tfloat64,
        Pvalue=hl.tfloat64,
        Q=hl.tfloat64,
        Pvalue_het=hl.tfloat64,
        N=hl.tint32,
        N_pops=hl.tint32,
        AF_Allele2=hl.tfloat64,
        AF_Cases=hl.tfloat64,
        AF_Controls=hl.tfloat64,
    )
    saige_entry_type = hl.tstruct(
        AC_Allele2=hl.tint32,
        AF_Allele2=hl.tfloat64,
        MissingRate=hl.tfloat64,
        BETA=hl.tfloat64,
        SE=hl.tfloat64,
        var=hl.tfloat64,
        **{"p.value.NA": hl.tfloat64},
        **{"Is.SPA": hl.tbool},
        AF_case=hl.tfloat64,
        AF_ctrl=hl.tfloat64,
        Pvalue=hl.tfloat64,
        hq_exp_AC=hl.tbool,
    )

    write_partitioned(build_mt(meta_entry, meta_entry_type), META_OUTPUT, INTERVALS)
    normalise(META_OUTPUT)
    write_partitioned(build_mt(saige_entry, saige_entry_type), SAIGE_OUTPUT, None)
    normalise(SAIGE_OUTPUT)

    for output in (META_OUTPUT, SAIGE_OUTPUT):
        print(f"Wrote {output.relative_to(REPO_ROOT)}")


if __name__ == "__main__":
    main()
