//! Background sort of the visible rows by one column. Only that column is read,
//! one row group at a time and only for visible rows. A stable polars
//! `arg_sort` then yields the permutation; nulls sort last and ties keep file
//! order. Memory is checked against a budget before and during the scan.
use super::filter::sparse_selection;
use crate::{
    file::{
        rows::{batch_series, project},
        sample_data::{ParquetSampleData, catch_polars_panic},
    },
    jobs::{Task, Worker},
    view::{RowIndex, SortedRows},
};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use polars::prelude::*;
use std::{
    fs::File,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

/// Upper bound on what a sort may hold in memory: row ids, decoded values,
/// the sort indices and the resulting permutation.
pub(crate) const SORT_BUDGET: usize = 1 << 30;
/// Per-row overhead besides the value: the row id, the `arg_sort` index and
/// the permutation entry, 4 bytes each.
const ROW_OVERHEAD: usize = 12;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SortDir {
    Ascending,
    Descending,
}

/// The sort the user asked for, by source column name so it survives column
/// filters hiding or reordering that column.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SortSpec {
    pub column: String,
    pub dir: SortDir,
}

impl SortSpec {
    pub fn arrow(&self) -> char {
        arrow(self.dir == SortDir::Descending)
    }

    /// `^` on `column` cycles ascending → descending → off. A different column
    /// replaces the current sort, starting ascending.
    pub fn cycle(current: Option<&SortSpec>, column: &str) -> Option<SortSpec> {
        let dir = match current {
            Some(spec) if spec.column == column => match spec.dir {
                SortDir::Ascending => SortDir::Descending,
                SortDir::Descending => return None,
            },
            _ => SortDir::Ascending,
        };
        Some(SortSpec {
            column: column.to_string(),
            dir,
        })
    }

    /// The sort that produced the rows on screen, if any.
    pub fn applied(rows: &RowIndex) -> Option<SortSpec> {
        match rows {
            RowIndex::Sorted(sorted) => Some(SortSpec {
                column: sorted.column.clone(),
                dir: if sorted.descending {
                    SortDir::Descending
                } else {
                    SortDir::Ascending
                },
            }),
            _ => None,
        }
    }
}

pub fn arrow(descending: bool) -> char {
    if descending { '▼' } else { '▲' }
}

/// Polars orders NaN above every number, which would fill the top of a
/// descending sort with NaN. Sort it with the nulls instead: last in both
/// directions. Only the sort key changes; cells still display "NaN".
fn nan_as_null(values: Series) -> PolarsResult<Series> {
    Ok(match values.dtype() {
        DataType::Float64 => {
            let values = values.f64()?;
            values.set(&values.is_nan(), None)?.into_series()
        }
        DataType::Float32 => {
            let values = values.f32()?;
            values.set(&values.is_nan(), None)?.into_series()
        }
        _ => values,
    })
}

pub(crate) struct SortRequest {
    pub path: String,
    pub column: String,
    pub descending: bool,
    /// The rows to sort; a sorted index sorts its underlying set.
    pub rows: RowIndex,
    pub total_rows: usize,
}

pub(crate) type SortWorker = Worker<SortRequest>;

fn human_bytes(bytes: usize) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

fn too_large(bytes: usize) -> String {
    format!(
        "Too large to sort (≈{}, limit {}); filter rows first",
        human_bytes(bytes),
        human_bytes(SORT_BUDGET)
    )
}

impl Task for SortRequest {
    type Output = RowIndex;
    type Update = std::convert::Infallible;
    type Cache = ();
    const NAME: &'static str = "parqeye-sort";

    fn run(
        &self,
        cancel: &AtomicBool,
        progress: &AtomicUsize,
        _: &mut (),
        _: &mut dyn FnMut(Self::Update) -> bool,
    ) -> Result<RowIndex, String> {
        let base = match self.rows.unsorted() {
            RowIndex::Filtered(rows) => Some(rows),
            _ => None,
        };
        let count = self.rows.len(self.total_rows);
        let sorted = |order| {
            RowIndex::Sorted(Arc::new(SortedRows {
                order,
                base: base.clone(),
                column: self.column.clone(),
                descending: self.descending,
            }))
        };
        if count > u32::MAX as usize {
            return Err(too_large(count.saturating_mul(ROW_OVERHEAD)));
        }
        if cancel.load(Ordering::Relaxed) || count == 0 {
            return Ok(sorted(Vec::new()));
        }

        let names = [self.column.clone()];
        let types = ParquetSampleData::column_types(&self.path, &names)?;
        if types[0].is_nested() {
            return Err(format!(
                "Cannot sort by nested column '{}' ({})",
                self.column, types[0]
            ));
        }

        let file = File::open(&self.path).map_err(|e| e.to_string())?;
        let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
            .map_err(|e| e.to_string())?;
        // Refuse before reading any data: estimate decoded bytes per row from
        // the column chunks' uncompressed sizes. Strings and binary values
        // also carry a 16-byte view each once decoded.
        let column_bytes: i64 = metadata
            .metadata()
            .row_groups()
            .iter()
            .flat_map(|rg| rg.columns())
            .filter(|chunk| chunk.column_path().parts().first() == Some(&self.column))
            .map(|chunk| chunk.uncompressed_size())
            .sum();
        let view = if types[0].is_string() || types[0].is_binary() {
            16
        } else {
            0
        };
        let per_row =
            ROW_OVERHEAD + view + (column_bytes.max(0) as usize).div_ceil(self.total_rows.max(1));
        let estimate = count.saturating_mul(per_row);
        if estimate > SORT_BUDGET {
            return Err(too_large(estimate));
        }

        let mut ids: Vec<u32> = Vec::with_capacity(count);
        let mut values: Option<Series> = None;
        let mut value_bytes = 0usize;
        let mut start = 0usize;
        for (group, rg) in metadata.metadata().row_groups().iter().enumerate() {
            if cancel.load(Ordering::Relaxed) {
                return Ok(sorted(Vec::new()));
            }
            let end = start + rg.num_rows() as usize;
            if let Some(rows) = &base
                && rows.range_cardinality(start as u64..end as u64) == 0
            {
                start = end;
                progress.store(end, Ordering::Relaxed);
                continue;
            }
            let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
                file.try_clone().map_err(|e| e.to_string())?,
                metadata.clone(),
            )
            .with_row_groups(vec![group]);
            let selection = base
                .as_ref()
                .and_then(|rows| sparse_selection(rows, start, end, cancel));
            let mut selected_ids = match (&base, &selection) {
                (Some(rows), Some(_)) => {
                    let mut iter = rows.iter();
                    iter.advance_to(start as u64);
                    Some(iter)
                }
                _ => None,
            };
            let builder = project(builder, &names)?;
            let builder = match selection {
                Some(selection) => builder.with_row_selection(selection),
                None => builder,
            };
            let reader = builder.build().map_err(|e| e.to_string())?;
            let mut file_row = start;
            for batch in reader {
                if cancel.load(Ordering::Relaxed) {
                    return Ok(sorted(Vec::new()));
                }
                let batch = batch.map_err(|e| e.to_string())?;
                let series = batch_series(&batch, &names, &types)?
                    .pop()
                    .ok_or("Missing sort column")?;
                let mut keep = Vec::with_capacity(batch.num_rows());
                for _ in 0..batch.num_rows() {
                    if let Some(iter) = &mut selected_ids {
                        file_row = iter.next().ok_or("Unable to map filtered row")? as usize;
                    }
                    let eligible = base
                        .as_ref()
                        .is_none_or(|rows| rows.contains(file_row as u64));
                    if eligible {
                        ids.push(file_row as u32);
                    }
                    keep.push(eligible);
                    file_row += 1;
                }
                let series = if keep.iter().all(|&k| k) {
                    series
                } else {
                    let mask = BooleanChunked::from_slice(PlSmallStr::EMPTY, &keep);
                    series.filter(&mask).map_err(|e| e.to_string())?
                };
                value_bytes += series.estimated_size();
                match &mut values {
                    Some(values) => {
                        values.append(&series).map_err(|e| e.to_string())?;
                    }
                    None => values = Some(series),
                }
                progress.store(file_row, Ordering::Relaxed);
                // The estimate comes from encoded sizes; decoded values can be
                // larger, so keep checking the real total as rows arrive.
                let used = ids.len() * ROW_OVERHEAD + value_bytes;
                if used > SORT_BUDGET {
                    let projected = used / ids.len().max(1) * count;
                    return Err(too_large(projected.max(used)));
                }
            }
            start = end;
            progress.store(end, Ordering::Relaxed);
        }

        let Some(values) = values else {
            return Ok(sorted(Vec::new()));
        };
        if values.len() != ids.len() {
            return Err("Sort column and row ids differ in length".into());
        }
        if cancel.load(Ordering::Relaxed) {
            return Ok(sorted(Vec::new()));
        }
        let options = SortOptions {
            descending: self.descending,
            nulls_last: true,
            multithreaded: true,
            maintain_order: true,
            limit: None,
        };
        let indices = catch_polars_panic(std::panic::AssertUnwindSafe(|| {
            // Per-batch chunks are combined once, so the values exist twice
            // only briefly, and never alongside the permutation.
            let values = nan_as_null(values.rechunk())?;
            Ok(values.arg_sort(options))
        }))
        .map_err(|e| format!("Cannot sort column '{}': {e}", self.column))?;
        drop(values);
        let order = indices
            .into_no_null_iter()
            .map(|i| ids[i as usize])
            .collect();
        Ok(sorted(order))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::tabs::visualize::filter::tests::Fixture;
    use arrow::{
        array::{ArrayRef, Float64Array, Int32Array, ListArray, StringArray},
        datatypes::{DataType as ArrowType, Field, Int32Type, Schema},
        record_batch::RecordBatch,
    };
    use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
    use roaring::RoaringTreemap;
    use std::sync::atomic::AtomicU64;

    pub(crate) const ROWS: usize = 6005;

    /// `score` is a scrambled permutation with ties (`row % 1000`) and nulls
    /// every 7th row; `name` is text; `tags` is nested. Several row groups.
    pub(crate) fn fixture() -> Fixture {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "parqeye-sort-{}-{}.parquet",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowType::Int32, false),
            Field::new("score", ArrowType::Float64, true),
            Field::new("name", ArrowType::Utf8, false),
            Field::new(
                "tags",
                ArrowType::List(Arc::new(Field::new_list_field(ArrowType::Int32, true))),
                true,
            ),
        ]));
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from_iter_values(0..ROWS as i32)),
            Arc::new(Float64Array::from(
                (0..ROWS)
                    .map(|row| (row % 7 != 3).then_some(score(row)))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|row| format!("n{:05}", (row * 7919) % ROWS)),
            )),
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
                (0..ROWS).map(|row| Some([Some(row as i32)])),
            )),
        ];
        let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2500))
            .build();
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Fixture(path)
    }

    pub(crate) fn score(row: usize) -> f64 {
        ((row * 7919) % 1000) as f64
    }

    fn request(path: &str, column: &str, descending: bool, rows: RowIndex) -> SortRequest {
        SortRequest {
            path: path.into(),
            column: column.into(),
            descending,
            rows,
            total_rows: ROWS,
        }
    }

    fn run(request: SortRequest) -> Result<RowIndex, String> {
        request.run(
            &AtomicBool::new(false),
            &AtomicUsize::new(0),
            &mut (),
            &mut |never| match never {},
        )
    }

    fn order(rows: &RowIndex) -> Vec<usize> {
        (0..rows.len(ROWS))
            .map(|p| rows.file_row(p).unwrap())
            .collect()
    }

    /// Reference order: stable on file order, nulls last in both directions.
    pub(crate) fn expected(rows: impl Iterator<Item = usize>, descending: bool) -> Vec<usize> {
        let mut rows: Vec<usize> = rows.collect();
        rows.sort_by(|&a, &b| {
            let key = |row: usize| (row % 7 != 3).then_some(score(row));
            match (key(a), key(b)) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some(_), None) => std::cmp::Ordering::Less,
                (Some(x), Some(y)) if descending => y.total_cmp(&x),
                (Some(x), Some(y)) => x.total_cmp(&y),
            }
        });
        rows
    }

    #[test]
    fn sorts_all_rows_stably_with_nulls_last_in_both_directions() {
        let fixture = fixture();
        let path = fixture.0.to_str().unwrap();
        for descending in [false, true] {
            let rows = run(request(path, "score", descending, RowIndex::All)).unwrap();
            assert_eq!(order(&rows), expected(0..ROWS, descending), "{descending}");
            let RowIndex::Sorted(sorted) = &rows else {
                panic!("expected a sorted index")
            };
            assert_eq!(sorted.base, None);
            assert_eq!(sorted.column, "score");
            assert_eq!(sorted.descending, descending);
            assert_eq!(rows.unsorted(), RowIndex::All);
        }
        let names = run(request(path, "name", false, RowIndex::All)).unwrap();
        let mut by_name: Vec<_> = (0..ROWS).collect();
        by_name.sort_by_key(|row| (row * 7919) % ROWS);
        assert_eq!(order(&names), by_name);
    }

    #[test]
    fn sorts_only_filtered_rows_sparse_and_dense_and_keeps_the_filter_set() {
        let fixture = fixture();
        let path = fixture.0.to_str().unwrap();
        // Sparse (row selection) and dense (scan and skip) filtered sets, plus
        // a sorted index, which must sort its underlying set.
        let sparse: RoaringTreemap = (0..ROWS as u64).step_by(97).collect();
        let dense: RoaringTreemap = (0..ROWS as u64).filter(|r| r % 5 != 0).collect();
        for set in [sparse, dense] {
            let set = Arc::new(set);
            let rows = run(request(
                path,
                "score",
                true,
                RowIndex::Filtered(Arc::clone(&set)),
            ))
            .unwrap();
            let want = expected(set.iter().map(|r| r as usize), true);
            assert_eq!(order(&rows), want);
            assert_eq!(rows.unsorted(), RowIndex::Filtered(Arc::clone(&set)));
            let resorted = run(request(path, "score", false, rows)).unwrap();
            assert_eq!(
                order(&resorted),
                expected(set.iter().map(|r| r as usize), false)
            );
        }
        let empty = run(request(
            path,
            "score",
            false,
            RowIndex::Filtered(Arc::default()),
        ))
        .unwrap();
        assert_eq!(empty.len(ROWS), 0);
    }

    #[test]
    fn refuses_nested_columns_missing_files_and_cancelled_jobs_return_early() {
        let fixture = fixture();
        let path = fixture.0.to_str().unwrap();
        let error = run(request(path, "tags", false, RowIndex::All)).unwrap_err();
        assert!(
            error.starts_with("Cannot sort by nested column 'tags'"),
            "{error}"
        );
        assert!(run(request("nonexistent.parquet", "id", false, RowIndex::All)).is_err());
        let cancelled = request("nonexistent.parquet", "id", false, RowIndex::All).run(
            &AtomicBool::new(true),
            &AtomicUsize::new(0),
            &mut (),
            &mut |never| match never {},
        );
        assert!(cancelled.is_ok());
    }

    #[test]
    fn cycle_replaces_other_columns_and_turns_off_after_descending() {
        let asc = SortSpec::cycle(None, "a").unwrap();
        assert_eq!(asc.dir, SortDir::Ascending);
        assert_eq!(asc.arrow(), '▲');
        let desc = SortSpec::cycle(Some(&asc), "a").unwrap();
        assert_eq!(desc.dir, SortDir::Descending);
        assert_eq!(desc.arrow(), '▼');
        assert_eq!(SortSpec::cycle(Some(&desc), "a"), None);
        assert_eq!(SortSpec::cycle(Some(&desc), "b").unwrap().column, "b");
        assert_eq!(
            SortSpec::cycle(Some(&desc), "b").unwrap().dir,
            SortDir::Ascending
        );
    }

    #[test]
    fn sorts_by_native_type_not_display_text() {
        use arrow::array::{
            BooleanArray, Date32Array, Decimal128Array, DictionaryArray, Int64Array,
            TimestampMicrosecondArray, UInt8Array,
        };
        // Text order of these values is "-1, 10, 100, 2, 9"; native order is
        // "-1, 2, 9, 10, 100", i.e. file rows 4, 3, 1, 0, 2.
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("i64", Arc::new(Int64Array::from(vec![10, 9, 100, 2, -1]))),
            ("u8", Arc::new(UInt8Array::from(vec![10, 9, 100, 2, 0]))),
            (
                "f64",
                Arc::new(Float64Array::from(vec![10.5, 9.0, 100.0, 2.25, -1.0])),
            ),
            (
                "decimal",
                Arc::new(
                    Decimal128Array::from(vec![1000, 900, 10000, 200, -100])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
            ),
            ("date", Arc::new(Date32Array::from(vec![10, 9, 100, 2, -1]))),
            (
                "timestamp",
                Arc::new(TimestampMicrosecondArray::from(vec![10, 9, 100, 2, -1])),
            ),
            (
                "dictionary",
                Arc::new(DictionaryArray::<Int32Type>::new(
                    Int32Array::from(vec![0, 1, 2, 3, 4]),
                    Arc::new(Int64Array::from(vec![10, 9, 100, 2, -1])),
                )),
            ),
            (
                "text",
                Arc::new(StringArray::from(vec!["10", "9", "100", "2", "-1"])),
            ),
            (
                "bool",
                Arc::new(BooleanArray::from(vec![true, false, true, false, true])),
            ),
        ];
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(
            schema.clone(),
            columns.iter().map(|(_, a)| a.clone()).collect(),
        )
        .unwrap();
        let fixture = Fixture(
            std::env::temp_dir().join(format!("parqeye-sort-types-{}.parquet", std::process::id())),
        );
        let mut writer =
            ArrowWriter::try_new(File::create(&fixture.0).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let path = fixture.0.to_str().unwrap();
        let sort = |column: &str| {
            let rows = SortRequest {
                path: path.into(),
                column: column.into(),
                descending: false,
                rows: RowIndex::All,
                total_rows: 5,
            }
            .run(
                &AtomicBool::new(false),
                &AtomicUsize::new(0),
                &mut (),
                &mut |never| match never {},
            )
            .unwrap();
            (0..5)
                .map(|p| rows.file_row(p).unwrap())
                .collect::<Vec<_>>()
        };
        for column in [
            "i64",
            "u8",
            "f64",
            "decimal",
            "date",
            "timestamp",
            "dictionary",
        ] {
            assert_eq!(sort(column), [4, 3, 1, 0, 2], "{column}");
        }
        // A String column sorts as text, its native type, even if it holds digits.
        assert_eq!(sort("text"), [4, 0, 2, 3, 1]);
        assert_eq!(sort("bool"), [1, 3, 0, 2, 4]);
    }

    #[test]
    fn nan_sorts_last_with_nulls_in_both_directions() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("f64", ArrowType::Float64, true),
            Field::new("f32", ArrowType::Float32, true),
        ]));
        let values = [
            Some(2.0),
            Some(f64::NAN),
            None,
            Some(-1.0),
            Some(f64::NAN),
            Some(5.0),
        ];
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(values.to_vec())),
                Arc::new(arrow::array::Float32Array::from(
                    values
                        .iter()
                        .map(|v| v.map(|v| v as f32))
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        let fixture = Fixture(
            std::env::temp_dir().join(format!("parqeye-sort-nan-{}.parquet", std::process::id())),
        );
        let mut writer =
            ArrowWriter::try_new(File::create(&fixture.0).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        for column in ["f64", "f32"] {
            for (descending, want) in [(false, [3, 0, 5, 1, 2, 4]), (true, [5, 0, 3, 1, 2, 4])] {
                let rows = run(SortRequest {
                    path: fixture.0.to_str().unwrap().into(),
                    column: column.into(),
                    descending,
                    rows: RowIndex::All,
                    total_rows: 6,
                })
                .unwrap();
                let order: Vec<_> = (0..6).map(|p| rows.file_row(p).unwrap()).collect();
                // Numbers in order, then NaN and nulls together in file order.
                assert_eq!(order, want, "{column} descending={descending}");
            }
        }
    }

    #[test]
    fn budget_messages_are_human_readable() {
        assert_eq!(human_bytes(512), "512 B");
        assert_eq!(human_bytes(3 * (1 << 30) + (1 << 29)), "3.5 GB");
        assert!(too_large(1 << 32).starts_with("Too large to sort (≈4.0 GB, limit 1.0 GB)"));
    }
}
