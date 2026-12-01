//! Maps visible row positions to original, zero-based file rows.
use roaring::RoaringTreemap;
use std::sync::Arc;

/// A sort permutation over the rows that were visible when it was computed.
/// `order[k]` is the file row shown at view position `k`. `base` is the
/// filtered set it was built from (None = every row), so later filters still
/// scan only those rows and clearing the sort is instant. The source column
/// and direction travel with the permutation, so what the header shows always
/// describes the rows on screen, even while a different sort is computing.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SortedRows {
    pub order: Vec<u32>,
    pub base: Option<Arc<RoaringTreemap>>,
    pub column: String,
    pub descending: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum RowIndex {
    #[default]
    All,
    Filtered(Arc<RoaringTreemap>),
    Sorted(Arc<SortedRows>),
}
impl RowIndex {
    pub fn same_rows(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::All, Self::All) => true,
            (Self::Filtered(a), Self::Filtered(b)) => Arc::ptr_eq(a, b),
            (Self::Sorted(a), Self::Sorted(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
    pub fn len(&self, total: usize) -> usize {
        match self {
            Self::All => total,
            Self::Filtered(rows) => rows.len() as usize,
            Self::Sorted(sorted) => sorted.order.len(),
        }
    }
    pub fn is_empty(&self, total: usize) -> bool {
        self.len(total) == 0
    }
    pub fn is_sorted(&self) -> bool {
        matches!(self, Self::Sorted(_))
    }
    /// The same set of rows in file order: what filters scan and what a
    /// cleared sort returns to.
    pub fn unsorted(&self) -> RowIndex {
        match self {
            Self::Sorted(sorted) => sorted.base.clone().map_or(Self::All, Self::Filtered),
            other => other.clone(),
        }
    }
    pub fn file_row(&self, position: usize) -> Option<usize> {
        match self {
            Self::All => Some(position),
            Self::Filtered(rows) => rows.select(position as u64).map(|r| r as usize),
            Self::Sorted(sorted) => sorted.order.get(position).map(|&r| r as usize),
        }
    }
    /// Position of the first visible file row >= `row`, or None after the end.
    /// In a sorted view that is the visible row with the smallest file row at
    /// or after `row`, found by a linear scan rather than an inverse array.
    pub fn position_at_or_after(&self, row: usize, total: usize) -> Option<usize> {
        let position = match self {
            Self::All => row,
            Self::Filtered(rows) => {
                if row == 0 {
                    0
                } else {
                    rows.rank(row as u64 - 1) as usize
                }
            }
            Self::Sorted(sorted) => {
                let mut best: Option<(u32, usize)> = None;
                for (position, &file_row) in sorted.order.iter().enumerate() {
                    if file_row as usize == row {
                        return Some(position);
                    }
                    if file_row as usize > row && best.is_none_or(|(value, _)| file_row < value) {
                        best = Some((file_row, position));
                    }
                }
                return best.map(|(_, position)| position);
            }
        };
        (position < self.len(total)).then_some(position)
    }
    /// Keep a sort order but only the rows in `keep`; used when a filter
    /// narrows a sorted view, so it never needs re-sorting.
    pub fn narrow_sorted(sorted: &SortedRows, keep: Arc<RoaringTreemap>) -> RowIndex {
        let order = sorted
            .order
            .iter()
            .copied()
            .filter(|&row| keep.contains(u64::from(row)))
            .collect();
        Self::Sorted(Arc::new(SortedRows {
            order,
            base: Some(keep),
            column: sorted.column.clone(),
            descending: sorted.descending,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rank_select_preserves_file_rows_and_handles_empty_and_end() {
        let rows = RowIndex::Filtered(Arc::new(
            [2, 5, 9, u32::MAX as u64 + 3].into_iter().collect(),
        ));
        assert_eq!(rows.len(usize::MAX), 4);
        for (position, file) in [2, 5, 9, u32::MAX as usize + 3].into_iter().enumerate() {
            assert_eq!(rows.file_row(position), Some(file));
            assert_eq!(rows.position_at_or_after(file, usize::MAX), Some(position));
        }
        assert_eq!(rows.position_at_or_after(3, usize::MAX), Some(1));
        assert_eq!(rows.file_row(4), None);
        assert_eq!(
            rows.position_at_or_after(u32::MAX as usize + 4, usize::MAX),
            None
        );
        assert_eq!(RowIndex::All.position_at_or_after(10, 10), None);
        assert_eq!(
            RowIndex::Filtered(Arc::default()).position_at_or_after(0, 10),
            None
        );
    }

    #[test]
    fn sorted_rows_map_positions_find_file_rows_and_narrow_in_order() {
        let base: Arc<RoaringTreemap> = Arc::new([1, 4, 6, 9].into_iter().collect());
        let sorted = SortedRows {
            order: vec![9, 1, 6, 4],
            base: Some(Arc::clone(&base)),
            column: "a".into(),
            descending: true,
        };
        let rows = RowIndex::Sorted(Arc::new(sorted));
        assert_eq!(rows.len(100), 4);
        assert_eq!(
            (0..4)
                .map(|p| rows.file_row(p).unwrap())
                .collect::<Vec<_>>(),
            [9, 1, 6, 4]
        );
        assert_eq!(rows.file_row(4), None);
        // Exact hits, then the smallest visible file row after a hidden one.
        assert_eq!(rows.position_at_or_after(6, 100), Some(2));
        assert_eq!(rows.position_at_or_after(0, 100), Some(1));
        assert_eq!(rows.position_at_or_after(5, 100), Some(2));
        assert_eq!(rows.position_at_or_after(7, 100), Some(0));
        assert_eq!(rows.position_at_or_after(10, 100), None);
        assert_eq!(rows.unsorted(), RowIndex::Filtered(Arc::clone(&base)));
        assert!(rows.same_rows(&rows.clone()));

        let RowIndex::Sorted(sorted) = &rows else {
            unreachable!()
        };
        let narrowed = RowIndex::narrow_sorted(sorted, Arc::new([4, 9].into_iter().collect()));
        assert_eq!(
            (0..2)
                .map(|p| narrowed.file_row(p).unwrap())
                .collect::<Vec<_>>(),
            [9, 4]
        );
        let RowIndex::Sorted(narrowed) = &narrowed else {
            unreachable!()
        };
        assert_eq!((narrowed.column.as_str(), narrowed.descending), ("a", true));
        let all = RowIndex::Sorted(Arc::new(SortedRows {
            order: vec![2, 0, 1],
            ..SortedRows::default()
        }));
        assert_eq!(all.unsorted(), RowIndex::All);
        assert!(!all.same_rows(&RowIndex::Sorted(Arc::new(SortedRows::default()))));
    }
}
