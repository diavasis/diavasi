use bytes::Bytes;
use futures::future::BoxFuture;

use super::ordering::{LogicalCursor, OrderingValue, is_after};
use super::record::Record;

/// Deterministic in-memory source: records `1..=total_records`, ordered by
/// id, each with the same `payload_size`-byte payload.
#[derive(Debug, Clone)]
pub struct SyntheticSource {
    total_records: u64,
    payload_size: usize,
    /// One payload shared by every record.
    payload: Bytes,
}

impl SyntheticSource {
    /// Records `1..=total_records`, each with a `payload_size`-byte payload.
    ///
    /// ```
    /// use diavasi::core::{OrderingValue, SyntheticSource};
    /// let source = SyntheticSource::new(5, 4);
    /// let first = source.fetch_after(&None, 2);
    /// assert_eq!(first.len(), 2);
    /// let rest = source.fetch_after(&Some(OrderingValue::single_u64(2)), 10);
    /// assert_eq!(rest.len(), 3);
    /// ```
    pub fn new(total_records: u64, payload_size: usize) -> Self {
        Self {
            total_records,
            payload_size,
            payload: Bytes::from(vec![0xAB; payload_size]),
        }
    }

    /// Number of records the source holds.
    pub fn total_records(&self) -> u64 {
        self.total_records
    }

    /// Payload length of every record, in bytes.
    pub fn payload_size(&self) -> usize {
        self.payload_size
    }

    /// Record `id`, or `None` outside `1..=total_records`.
    pub fn record_at(&self, id: u64) -> Option<Record> {
        if id == 0 || id > self.total_records {
            return None;
        }
        Some(Record {
            ordering: OrderingValue::single_u64(id),
            payload: self.payload.clone(),
        })
    }

    /// Fetch up to `limit` records strictly after `cursor`.
    pub fn fetch_after(&self, cursor: &LogicalCursor, limit: usize) -> Vec<Record> {
        if limit == 0 {
            return Vec::new();
        }
        let start = match cursor {
            None => 1u64,
            Some(v) => match v.atoms() {
                [super::ordering::OrderingAtom::U64(x)] => x.saturating_add(1),
                _ => 1,
            },
        };
        let mut out = Vec::new();
        let mut id = start;
        while out.len() < limit && id <= self.total_records {
            if let Some(r) = self.record_at(id) {
                debug_assert!(is_after(cursor, &r.ordering));
                out.push(r);
            }
            id += 1;
        }
        out
    }

    /// Every record after `cursor`.
    pub fn resume(&self, cursor: &LogicalCursor) -> Vec<Record> {
        self.fetch_after(cursor, usize::MAX)
    }
}

/// Failure while reading an external source. The kind decides what the
/// supervisor does next.
///
/// `Transient` and `Throttled` restart the group. `Contract`, `Missing`, and
/// `VersionMismatch` stop it: the runtime does not substitute a newer object
/// for one that disappeared or failed its validator.
///
/// ```
/// use diavasi::core::SourceError;
/// let missing = SourceError::Missing("gone".into());
/// assert!(missing.stops_the_group());
/// assert!(!missing.is_transient());
/// let mismatch = SourceError::VersionMismatch("etag".into());
/// assert!(mismatch.stops_the_group());
/// assert!(!mismatch.is_transient());
/// let slow = SourceError::Throttled("slow".into());
/// assert!(!slow.stops_the_group());
/// assert!(slow.is_transient());
/// let down = SourceError::Transient("down".into());
/// assert!(!down.stops_the_group());
/// assert!(down.is_transient());
/// let bad = SourceError::Contract("bad".into());
/// assert!(bad.stops_the_group());
/// assert!(!bad.is_transient());
/// ```
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SourceError {
    /// The source could not be reached or did not answer: a dropped
    /// connection, a timeout, a server that is down. The group restarts with
    /// growing delays until the source answers.
    #[error("{0}")]
    Transient(String),
    /// The data broke the declared contract: a value of the wrong type, a
    /// record that cannot be decoded, a record that is not after the cursor,
    /// entries removed before delivery. Reading again returns the same data,
    /// so the group stops until an operator fixes the source or the spec.
    #[error("{0}")]
    Contract(String),
    /// The named object or file is gone. The group stops rather than reading
    /// a different version.
    #[error("{0}")]
    Missing(String),
    /// A conditional validator (ETag, version id, or digest) failed. The
    /// group stops rather than accepting newer bytes.
    #[error("{0}")]
    VersionMismatch(String),
    /// The source asked the reader to slow down. Retried like [`Self::Transient`].
    #[error("{0}")]
    Throttled(String),
}

impl SourceError {
    /// The error text without its kind.
    pub fn message(&self) -> &str {
        match self {
            Self::Transient(message)
            | Self::Contract(message)
            | Self::Missing(message)
            | Self::VersionMismatch(message)
            | Self::Throttled(message) => message,
        }
    }

    /// True when the supervisor should restart the group.
    ///
    /// [`SourceError::Transient`] and [`SourceError::Throttled`] are retryable.
    /// A missing object or a failed validator is not.
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Transient(_) | Self::Throttled(_))
    }

    /// True when restarting would repeat the same failure.
    pub fn stops_the_group(&self) -> bool {
        matches!(
            self,
            Self::Contract(_) | Self::Missing(_) | Self::VersionMismatch(_)
        )
    }
}

/// Why an exact fetch did not return a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExactMissKind {
    /// The source has no object for this identity.
    SourceMissing,
    /// The object is there, but not at the pinned version or ETag.
    VersionMismatch,
}

/// Records an exact fetch found, plus identities it refused to inject.
#[derive(Clone, Debug, Default)]
pub struct ExactPage {
    /// Identities the source could load.
    pub records: Vec<Record>,
    /// Identities the source refused, with the reason.
    pub misses: Vec<(OrderingValue, ExactMissKind)>,
}

impl ExactPage {
    /// A page of records and no misses.
    pub fn records(records: Vec<Record>) -> Self {
        Self {
            records,
            misses: Vec::new(),
        }
    }
}

/// One page from a reconcile lookback scan.
///
/// A mid-window page has `window_complete: false` and `continuation: Some(last_key)`.
/// The next call passes that continuation and resumes after it. The last page
/// has `window_complete: true` and `continuation: None`. `below_window_hint`
/// is not the late signal; late rows are a positive change in `band_counts`.
#[derive(Debug, Clone, Default)]
pub struct ReconcileScanPage {
    /// Records observed in the window (payload included when scheduling delivery).
    pub records: Vec<Record>,
    /// Continuation cursor inside the window (`None` when the page finishes the window).
    pub continuation: LogicalCursor,
    /// True when this page finished the configured window.
    pub window_complete: bool,
    /// Unused for late detection. Adapters set this to 0.
    ///
    /// A row that commits behind the window is counted by a later recount of
    /// [`Self::band_counts`], not by this hint.
    pub below_window_hint: u64,
    /// Recounts of fixed bands `[lo, hi)`.
    pub band_counts: Vec<BandCount>,
}

/// One recount of a fixed key band.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BandCount {
    /// Inclusive low key.
    pub lo: OrderingValue,
    /// Exclusive high key.
    pub hi: OrderingValue,
    /// Rows in `[lo, hi)`.
    pub count: u64,
}

/// An ordered source a group reads. Adapters implement it; the runtime calls
/// it from one task at a time.
///
/// `fetch_after` returns up to `limit` records strictly after `cursor`, in
/// increasing [`OrderingValue`] order. `cursor == None` starts at the first
/// record. An empty `Ok` vector means the source has nothing further, and
/// the group can drain. Return [`SourceError::Transient`] when the source
/// could not be reached; the runtime retries it with backoff. Return
/// [`SourceError::Contract`] when the data is wrong; the runtime stops the
/// group.
///
/// `reconcile_scan` reads the inclusive window `[window_lo, window_hi]`.
/// `continuation == None` starts at `window_lo`. A later page passes the
/// previous page's `continuation` and resumes after that key. `limit == 0`
/// returns no records. The default method returns [`SourceError::Contract`].
/// `fetch_exact` loads named keys, including ones outside the window. Its
/// default is also [`SourceError::Contract`].
///
/// ```
/// # tokio::runtime::Runtime::new().unwrap().block_on(async {
/// use bytes::Bytes;
/// use diavasi::core::{ExactPage, OrderingValue, Record, RecordSource, SourceError};
/// use futures::future::BoxFuture;
///
/// struct VecSource { rows: Vec<Record> }
///
/// impl RecordSource for VecSource {
///     fn fetch_after<'a>(
///         &'a mut self,
///         cursor: &'a Option<OrderingValue>,
///         limit: usize,
///     ) -> BoxFuture<'a, Result<Vec<Record>, SourceError>> {
///         let start = match cursor {
///             None => 0,
///             Some(cursor) => self
///                 .rows
///                 .iter()
///                 .position(|row| &row.ordering > cursor)
///                 .unwrap_or(self.rows.len()),
///         };
///         let end = (start + limit).min(self.rows.len());
///         let page = self.rows[start..end].to_vec();
///         Box::pin(async move { Ok(page) })
///     }
///
///     fn reconcile_scan<'a>(
///         &'a mut self,
///         window_lo: &'a Option<OrderingValue>,
///         window_hi: &'a Option<OrderingValue>,
///         continuation: &'a Option<OrderingValue>,
///         limit: usize,
///     ) -> BoxFuture<'a, Result<diavasi::core::ReconcileScanPage, SourceError>> {
///         let rows: Vec<Record> = self
///             .rows
///             .iter()
///             .filter(|row| {
///                 window_lo.as_ref().is_none_or(|lo| &row.ordering >= lo)
///                     && window_hi.as_ref().is_none_or(|hi| &row.ordering <= hi)
///                     && continuation.as_ref().is_none_or(|after| &row.ordering > after)
///             })
///             .take(limit)
///             .cloned()
///             .collect();
///         let more = rows.last().is_some_and(|last| {
///             self.rows.iter().any(|row| {
///                 &row.ordering > &last.ordering
///                     && window_hi.as_ref().is_none_or(|hi| &row.ordering <= hi)
///             })
///         });
///         let continuation = if more {
///             rows.last().map(|row| row.ordering.clone())
///         } else {
///             None
///         };
///         let window_complete = !more;
///         Box::pin(async move {
///             Ok(diavasi::core::ReconcileScanPage {
///                 records: rows,
///                 continuation,
///                 window_complete,
///                 below_window_hint: 0,
///                 band_counts: Vec::new(),
///             })
///         })
///     }
///
///     fn fetch_exact<'a>(
///         &'a mut self,
///         keys: &'a [OrderingValue],
///     ) -> BoxFuture<'a, Result<ExactPage, SourceError>> {
///         let records = keys
///             .iter()
///             .filter_map(|key| self.rows.iter().find(|row| &row.ordering == key).cloned())
///             .collect();
///         Box::pin(async move { Ok(ExactPage::records(records)) })
///     }
/// }
///
/// let row = |id| Record {
///     ordering: OrderingValue::single_u64(id),
///     payload: Bytes::from_static(b"x"),
/// };
/// let mut source = VecSource { rows: vec![row(1), row(2), row(3)] };
/// let first = source.fetch_after(&None, 10).await.unwrap();
/// assert_eq!(first.len(), 3);
/// let done = source
///     .fetch_after(&Some(OrderingValue::single_u64(3)), 10)
///     .await
///     .unwrap();
/// assert!(done.is_empty());
///
/// let page = source
///     .reconcile_scan(
///         &Some(OrderingValue::single_u64(1)),
///         &Some(OrderingValue::single_u64(3)),
///         &None,
///         2,
///     )
///     .await
///     .unwrap();
/// assert_eq!(page.records.len(), 2);
/// assert!(!page.window_complete);
/// assert!(page.continuation.is_some());
/// let last = source
///     .reconcile_scan(
///         &Some(OrderingValue::single_u64(1)),
///         &Some(OrderingValue::single_u64(3)),
///         &page.continuation,
///         2,
///     )
///     .await
///     .unwrap();
/// assert!(last.window_complete);
/// assert_eq!(last.records.len(), 1);
///
/// let exact = source
///     .fetch_exact(&[OrderingValue::single_u64(2)])
///     .await
///     .unwrap();
/// assert_eq!(exact.records.len(), 1);
///
/// struct ForwardOnly;
/// impl RecordSource for ForwardOnly {
///     fn fetch_after<'a>(
///         &'a mut self,
///         _cursor: &'a Option<OrderingValue>,
///         _limit: usize,
///     ) -> BoxFuture<'a, Result<Vec<Record>, SourceError>> {
///         Box::pin(async { Err(SourceError::Transient("down".into())) })
///     }
/// }
/// let err = ForwardOnly.fetch_after(&None, 1).await.unwrap_err();
/// assert!(matches!(err, SourceError::Transient(_)));
/// let err = ForwardOnly
///     .reconcile_scan(&None, &None, &None, 1)
///     .await
///     .unwrap_err();
/// assert!(matches!(err, SourceError::Contract(_)));
/// # });
/// ```
pub trait RecordSource: Send {
    /// Up to `limit` records strictly after `cursor`, in order.
    fn fetch_after<'a>(
        &'a mut self,
        cursor: &'a LogicalCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<Record>, SourceError>>;

    /// Bounded lookback scan for reconciled mode. Default: unsupported.
    ///
    /// `window_lo`/`window_hi` are inclusive bounds in key order. `continuation`
    /// resumes after the last returned key within the window (`None` at start).
    fn reconcile_scan<'a>(
        &'a mut self,
        _window_lo: &'a LogicalCursor,
        _window_hi: &'a LogicalCursor,
        _continuation: &'a LogicalCursor,
        _limit: usize,
    ) -> BoxFuture<'a, Result<ReconcileScanPage, SourceError>> {
        Box::pin(async {
            Err(SourceError::Contract(
                "reconcile_scan is not supported by this source".into(),
            ))
        })
    }

    /// Load records for these identities, including keys outside the lookback window.
    /// Default: the source does not support exact fetch.
    fn fetch_exact<'a>(
        &'a mut self,
        keys: &'a [OrderingValue],
    ) -> BoxFuture<'a, Result<ExactPage, SourceError>> {
        let _ = keys;
        Box::pin(async {
            Err(SourceError::Contract(
                "fetch_exact is not supported by this source".into(),
            ))
        })
    }

    /// Whether [`Self::count_bands`] can answer a non-empty band list.
    /// The runtime does not ask a source that returns false.
    fn supports_count_bands(&self) -> bool {
        false
    }

    /// Count rows in each half-open band. Empty input returns an empty vec.
    fn count_bands<'a>(
        &'a mut self,
        bands: &'a [(OrderingValue, OrderingValue)],
    ) -> BoxFuture<'a, Result<Vec<u64>, SourceError>> {
        Box::pin(async move {
            if bands.is_empty() {
                Ok(Vec::new())
            } else {
                Err(SourceError::Contract(
                    "count_bands is not supported by this source".into(),
                ))
            }
        })
    }
}

impl RecordSource for SyntheticSource {
    fn supports_count_bands(&self) -> bool {
        true
    }

    fn fetch_after<'a>(
        &'a mut self,
        cursor: &'a LogicalCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<Record>, SourceError>> {
        let records = SyntheticSource::fetch_after(self, cursor, limit);
        Box::pin(async move { Ok(records) })
    }

    fn reconcile_scan<'a>(
        &'a mut self,
        window_lo: &'a LogicalCursor,
        window_hi: &'a LogicalCursor,
        continuation: &'a LogicalCursor,
        limit: usize,
    ) -> BoxFuture<'a, Result<ReconcileScanPage, SourceError>> {
        let lo = match window_lo {
            Some(v) => match v.atoms() {
                [super::ordering::OrderingAtom::U64(x)] => *x,
                _ => 1,
            },
            None => 1,
        };
        let hi = match window_hi {
            Some(v) => match v.atoms() {
                [super::ordering::OrderingAtom::U64(x)] => (*x).min(self.total_records),
                _ => self.total_records,
            },
            None => self.total_records,
        };
        let start = match continuation {
            Some(v) => match v.atoms() {
                [super::ordering::OrderingAtom::U64(x)] => x.saturating_add(1),
                _ => lo,
            },
            None => lo,
        }
        .max(lo);
        let mut records = Vec::new();
        let mut id = start;
        while records.len() < limit && id <= hi {
            if let Some(r) = self.record_at(id) {
                records.push(r);
            }
            id += 1;
        }
        let last = records.last().map(|r| r.ordering.clone());
        let finished = id > hi || (records.is_empty() && start > hi);
        let next = if finished { None } else { last };
        let window_complete = finished || next.is_none();
        // Synthetic ids are 1..=total; count how many exist strictly below lo.
        Box::pin(async move {
            Ok(ReconcileScanPage {
                records,
                continuation: next,
                window_complete,
                below_window_hint: 0,
                band_counts: Vec::new(),
            })
        })
    }

    fn count_bands<'a>(
        &'a mut self,
        bands: &'a [(OrderingValue, OrderingValue)],
    ) -> BoxFuture<'a, Result<Vec<u64>, SourceError>> {
        let mut counts = Vec::with_capacity(bands.len());
        for (lo, hi) in bands {
            let lo_id = match lo.atoms() {
                [super::ordering::OrderingAtom::U64(id)] => *id,
                _ => 0,
            };
            let hi_id = match hi.atoms() {
                [super::ordering::OrderingAtom::U64(id)] => *id,
                _ => 0,
            };
            let mut n = 0u64;
            let mut id = lo_id;
            while id < hi_id {
                if (1..=self.total_records).contains(&id) {
                    n += 1;
                }
                id += 1;
            }
            counts.push(n);
        }
        Box::pin(async move { Ok(counts) })
    }

    fn fetch_exact<'a>(
        &'a mut self,
        keys: &'a [OrderingValue],
    ) -> BoxFuture<'a, Result<ExactPage, SourceError>> {
        let mut records = Vec::new();
        for key in keys {
            if let [super::ordering::OrderingAtom::U64(id)] = key.atoms() {
                if let Some(record) = self.record_at(*id) {
                    records.push(record);
                }
            }
        }
        Box::pin(async move { Ok(ExactPage::records(records)) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::executor::block_on;

    #[test]
    fn fetch_and_resume() {
        let src = SyntheticSource::new(5, 4);
        assert_eq!(src.total_records(), 5);
        assert_eq!(src.payload_size(), 4);
        assert!(src.record_at(0).is_none());
        assert!(src.record_at(6).is_none());
        assert!(src.fetch_after(&None, 0).is_empty());
        let batch = src.fetch_after(&None, 3);
        assert_eq!(batch.len(), 3);
        assert_eq!(batch[0].ordering, OrderingValue::single_u64(1));
        let after = Some(batch[2].ordering.clone());
        let rest = src.fetch_after(&after, 10);
        assert_eq!(rest.len(), 2);
        assert_eq!(rest[0].ordering, OrderingValue::single_u64(4));
        assert_eq!(src.resume(&after).len(), 2);
        // Non-u64 cursor atoms fall back to the start of the stream.
        let wide = Some(
            OrderingValue::new(vec![
                crate::core::OrderingAtom::I64(1),
                crate::core::OrderingAtom::I64(2),
            ])
            .unwrap(),
        );
        assert_eq!(src.fetch_after(&wide, 1).len(), 1);
    }

    #[test]
    fn source_error_helpers_and_record_source_impl() {
        let transient = SourceError::Transient("down".into());
        assert!(transient.is_transient());
        assert!(!transient.stops_the_group());
        assert_eq!(transient.message(), "down");
        let contract = SourceError::Contract("bad".into());
        assert!(!contract.is_transient());
        assert!(contract.stops_the_group());
        assert_eq!(contract.message(), "bad");
        let missing = SourceError::Missing("gone".into());
        assert!(missing.stops_the_group());
        assert!(!missing.is_transient());
        let mismatch = SourceError::VersionMismatch("etag".into());
        assert!(mismatch.stops_the_group());
        let throttled = SourceError::Throttled("slowdown".into());
        assert!(throttled.is_transient());
        assert!(!throttled.stops_the_group());

        let mut src = SyntheticSource::new(2, 1);
        let page = block_on(RecordSource::fetch_after(&mut src, &None, 10)).unwrap();
        assert_eq!(page.len(), 2);
    }

    #[test]
    fn synthetic_reconcile_scan_pages_window() {
        let mut src = SyntheticSource::new(20, 1);
        let lo = Some(OrderingValue::single_u64(5));
        let hi = Some(OrderingValue::single_u64(12));
        let page = block_on(RecordSource::reconcile_scan(&mut src, &lo, &hi, &None, 3)).unwrap();
        assert_eq!(page.records.len(), 3);
        assert_eq!(page.records[0].ordering, OrderingValue::single_u64(5));
        assert!(page.continuation.is_some());
        assert!(!page.window_complete);
        let page2 = block_on(RecordSource::reconcile_scan(
            &mut src,
            &lo,
            &hi,
            &page.continuation,
            20,
        ))
        .unwrap();
        assert_eq!(
            page2.records.last().map(|r| r.ordering.clone()),
            Some(OrderingValue::single_u64(12))
        );
        assert!(page2.window_complete);
        assert!(page2.continuation.is_none());
    }

    struct Bare;

    impl RecordSource for Bare {
        fn fetch_after<'a>(
            &'a mut self,
            _cursor: &'a LogicalCursor,
            _limit: usize,
        ) -> BoxFuture<'a, Result<Vec<Record>, SourceError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    #[test]
    fn default_reconcile_methods_are_unsupported_and_synthetic_counts() {
        let mut bare = Bare;
        let err = block_on(RecordSource::reconcile_scan(
            &mut bare, &None, &None, &None, 1,
        ))
        .unwrap_err();
        assert!(err.to_string().contains("reconcile_scan"), "{err}");
        let err = block_on(RecordSource::fetch_exact(&mut bare, &[])).unwrap_err();
        assert!(err.to_string().contains("fetch_exact"), "{err}");
        assert!(
            block_on(RecordSource::count_bands(&mut bare, &[]))
                .unwrap()
                .is_empty()
        );
        let err = block_on(RecordSource::count_bands(
            &mut bare,
            &[(OrderingValue::single_u64(1), OrderingValue::single_u64(2))],
        ))
        .unwrap_err();
        assert!(err.to_string().contains("count_bands"), "{err}");

        let mut src = SyntheticSource::new(10, 1);
        let odd = OrderingValue::new(vec![crate::core::OrderingAtom::I64(1)]).unwrap();
        let counts = block_on(RecordSource::count_bands(
            &mut src,
            &[
                (OrderingValue::single_u64(2), OrderingValue::single_u64(5)),
                (odd.clone(), OrderingValue::single_u64(3)),
            ],
        ))
        .unwrap();
        assert_eq!(counts, vec![3, 2]);
        assert!(
            block_on(RecordSource::count_bands(&mut src, &[]))
                .unwrap()
                .is_empty()
        );
        let page = block_on(RecordSource::fetch_exact(
            &mut src,
            &[
                OrderingValue::single_u64(2),
                OrderingValue::single_u64(99),
                odd,
            ],
        ))
        .unwrap();
        assert_eq!(page.records.len(), 1);
        assert_eq!(page.records[0].ordering, OrderingValue::single_u64(2));
    }
}
