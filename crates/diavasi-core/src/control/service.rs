use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use crate::core::{GroupId, GroupLifecycle};
use crate::observe::GaugeSample;
use crate::runtime::{GroupSupervisor, RuntimeError, SourceFactory, SourceOpen};
use crate::store::{
    ConnectionRecord, DurableGroup, RedbStore, StateStore, StoreError, StoreKey, open_secret,
    seal_secret,
};

use super::dto::{
    BackupRequest, BackupView, CapabilityView, CheckpointView, ConnectionCreateRequest,
    ConnectionView, ConsumersView, DiagnosticsView, GroupCreateRequest, GroupView,
    QuarantineListView, ReconcileRequest, ReconcileView, RedriveRequest, RedriveView, StatusView,
    group_config_from_create,
};
use super::error::{ControlError, ControlResult};

pub const MAX_SECRET_BYTES: usize = 16 * 1024;
/// How long a metrics scrape waits for one group's live numbers.
const SCRAPE_WAIT: Duration = Duration::from_millis(250);
pub const MAX_CONFIG_JSON_BYTES: usize = 64 * 1024;

/// Control-plane facade over store + supervisor.
pub struct ControlService {
    store: Arc<RedbStore>,
    key: StoreKey,
    supervisor: Arc<Mutex<GroupSupervisor<RedbStore>>>,
    bind: String,
    /// The key lives only in this process. Secrets sealed with it could not
    /// be opened after a restart, so connection create is refused.
    ephemeral_key: bool,
    started: Instant,
    /// Full summary rows for the current unix second. Filters and pages are
    /// applied to this list, so many tabs share one computation.
    summary_cache: StdMutex<Option<(u64, Vec<super::dto::GroupSummaryRow>)>>,
    /// One fill at a time. Concurrent misses wait and then read the cache.
    summary_flight: Mutex<()>,
    /// Nonzero in tests. Zero uses the system clock.
    now_ms: AtomicU64,
    /// How many times the summary cache missed.
    summary_fills: AtomicU64,
}

impl ControlService {
    /// A service over `store`, sealing secrets with `key`. `bind` is reported by `status`.
    pub fn new(store: Arc<RedbStore>, key: StoreKey, bind: impl Into<String>) -> Self {
        let supervisor = GroupSupervisor::new(Arc::clone(&store));
        Self {
            store,
            key,
            supervisor: Arc::new(Mutex::new(supervisor)),
            bind: bind.into(),
            ephemeral_key: false,
            started: Instant::now(),
            summary_cache: StdMutex::new(None),
            summary_flight: Mutex::new(()),
            now_ms: AtomicU64::new(0),
            summary_fills: AtomicU64::new(0),
        }
    }

    /// Pin the clock used by rates and the summary cache. `0` returns to the
    /// system clock.
    #[cfg(test)]
    pub(crate) fn set_now_ms(&self, now_ms: u64) {
        self.now_ms.store(now_ms, Ordering::Relaxed);
    }

    fn now_ms(&self) -> u64 {
        match self.now_ms.load(Ordering::Relaxed) {
            0 => crate::samples::system_now_ms(),
            now => now,
        }
    }

    /// Summary computations since the process started. Tests check the cache.
    #[cfg(test)]
    pub(crate) fn summary_fills(&self) -> u64 {
        self.summary_fills.load(Ordering::Relaxed)
    }

    /// Process-local counters. The console and the tests read the same book the
    /// runtime writes.
    pub async fn observe(&self) -> crate::observe::Observe {
        self.supervisor.lock().await.observe()
    }

    /// One rate sample, using the service clock. `serve` calls this every second.
    pub async fn sample_rates(&self) {
        let observe = self.supervisor.lock().await.observe();
        observe.sample_rates(self.now_ms());
    }

    /// Mark the store key as temporary. Connection create is then refused.
    pub fn with_ephemeral_key(mut self) -> Self {
        self.ephemeral_key = true;
        self
    }

    /// The supervisor, shared with the data plane.
    pub fn supervisor(&self) -> Arc<Mutex<GroupSupervisor<RedbStore>>> {
        Arc::clone(&self.supervisor)
    }

    /// The store.
    pub fn store(&self) -> &Arc<RedbStore> {
        &self.store
    }

    /// Timing for group runtimes started from now on.
    pub async fn set_runtime_config(&self, config: crate::runtime::GroupRuntimeConfig) {
        self.supervisor.lock().await.set_runtime_config(config);
    }

    /// Install the factory that opens adapter sources.
    pub async fn install_source_factory(&self, factory: Arc<dyn SourceFactory>) {
        self.supervisor
            .lock()
            .await
            .set_source_factory(factory, self.key.clone());
    }

    /// Collect finished groups and run the restarts that are due. Sources are
    /// opened without holding the supervisor lock.
    pub async fn supervise_once(&self) -> ControlResult<Vec<GroupId>> {
        let plans = self.supervisor.lock().await.reap();
        let mut recovered = Vec::new();
        for plan in plans {
            let opened = plan.open().await;
            if let Ok(handle) = self.supervisor.lock().await.finish_start(opened) {
                recovered.push(handle.group_id().clone());
            }
        }
        Ok(recovered)
    }

    /// Start the groups that were running or draining when the process last
    /// stopped. A group whose source cannot open yet is retried with backoff.
    pub async fn resume_groups(&self) {
        let groups = match self.store.list_groups() {
            Ok(groups) => groups,
            Err(err) => {
                tracing::warn!(error = %err, "could not list groups to resume");
                return;
            }
        };
        for group in groups {
            if !matches!(
                group.lifecycle,
                GroupLifecycle::Running | GroupLifecycle::Draining
            ) {
                continue;
            }
            let id = group.group_id().clone();
            match self.start_group(id.as_str()).await {
                Ok(_) => tracing::info!(group_id = %id, "group resumed"),
                Err(err) => {
                    tracing::warn!(group_id = %id, error = %err, "group did not resume; retrying");
                    self.supervisor
                        .lock()
                        .await
                        .retry_later(&id, err.to_string());
                }
            }
        }
    }

    /// Save every running group's progress and stop supervising. Lifecycles
    /// are kept, so the groups resume at the next start.
    pub async fn shutdown_groups(&self) {
        self.supervisor.lock().await.shutdown_all().await;
    }

    /// `GET /ready`: succeeds when the store can be read.
    pub fn ready(&self) -> ControlResult<()> {
        self.store.list_groups()?;
        Ok(())
    }

    /// `GET /metrics`: Prometheus text with live gauges.
    pub async fn encode_metrics(&self) -> String {
        let (observe, handles) = {
            let sup = self.supervisor.lock().await;
            (sup.observe(), sup.running_handles())
        };
        // Ask every group at once, and skip a group that does not answer in
        // time rather than stall the scrape.
        let snapshots = futures::future::join_all(
            handles
                .iter()
                .map(|handle| tokio::time::timeout(SCRAPE_WAIT, handle.live_snapshot())),
        )
        .await;
        let mut samples = Vec::with_capacity(handles.len());
        for (handle, snapshot) in handles.iter().zip(snapshots) {
            if let Ok(Ok(snap)) = snapshot {
                samples.push(GaugeSample {
                    group_id: handle.group_id().as_str().to_string(),
                    buffer_records: snap.buffer_records as u64,
                    buffer_bytes: snap.buffer_bytes as u64,
                    inflight_records: snap.inflight_records as u64,
                    checkpoint_lag: (snap.buffer_records + snap.inflight_records) as u64,
                    consumer_count: snap.consumers.len() as u64,
                });
            }
        }
        observe.render(handles.len(), &samples)
    }

    /// `GET /v1/status`.
    pub async fn status(&self) -> StatusView {
        let running = {
            let mut sup = self.supervisor.lock().await;
            sup.collect_finished();
            sup.list_running()
        }
        .into_iter()
        .map(|g| g.to_string())
        .collect();
        StatusView {
            version: crate::VERSION.to_string(),
            schema_version: self.store.schema_version(),
            running_groups: running,
            bind: self.bind.clone(),
            uptime_secs: self.started.elapsed().as_secs(),
            store_bytes: self.store.file_bytes(),
        }
    }

    /// `POST /v1/connections`. Seals the secret; 409 when the id exists or the store key is temporary.
    pub fn create_connection(&self, req: ConnectionCreateRequest) -> ControlResult<ConnectionView> {
        validate_connection_create(&req)?;
        if self.ephemeral_key {
            return Err(ControlError::Conflict(
                "the server runs with a temporary store key; set DIAVASI_STORE_KEY so connection secrets survive a restart".into(),
            ));
        }
        if self.store.get_connection(&req.id)?.is_some() {
            return Err(ControlError::Conflict(format!(
                "connection already exists: {}",
                req.id
            )));
        }
        let sealed = seal_secret(&self.key, req.secret.as_bytes())?;
        let record = ConnectionRecord {
            id: req.id.clone(),
            kind: req.kind,
            config_json: req.config_json,
            sealed_secret: sealed,
        };
        self.store.put_connection(&record)?;
        Ok(connection_view(&record, Vec::new()))
    }

    /// `POST /v1/store/backup`: a consistent copy of the store at an absolute
    /// server path that does not exist yet. The server keeps running.
    pub fn backup(&self, req: BackupRequest) -> ControlResult<BackupView> {
        let path = std::path::Path::new(&req.path);
        if !path.is_absolute() {
            return Err(ControlError::BadRequest(
                "backup path must be absolute".into(),
            ));
        }
        if path.exists() {
            return Err(ControlError::Conflict(format!(
                "backup path already exists: {}",
                req.path
            )));
        }
        let summary = self.store.backup_to(path)?;
        Ok(BackupView {
            path: req.path,
            connections: summary.connections,
            groups: summary.groups,
        })
    }

    /// `GET /v1/connections`. Secrets are never returned.
    pub fn list_connections(&self) -> ControlResult<Vec<ConnectionView>> {
        let groups = self.store.list_groups()?;
        Ok(self
            .store
            .list_connections()?
            .iter()
            .map(|rec| {
                let users = groups
                    .iter()
                    .filter(|group| group.connection_id.as_deref() == Some(rec.id.as_str()))
                    .map(|group| group.group_id().as_str().to_string())
                    .collect();
                connection_view(rec, users)
            })
            .collect())
    }

    /// `GET /v1/connections/{id}`.
    pub fn get_connection(&self, id: &str) -> ControlResult<ConnectionView> {
        let rec = self
            .store
            .get_connection(id)?
            .ok_or_else(|| ControlError::NotFound(format!("connection not found: {id}")))?;
        let users = self
            .store
            .list_groups()?
            .iter()
            .filter(|group| group.connection_id.as_deref() == Some(id))
            .map(|group| group.group_id().as_str().to_string())
            .collect();
        Ok(connection_view(&rec, users))
    }

    /// Delete a connection that no group uses. A group bound to a missing
    /// connection could not start, so a connection in use is a conflict.
    pub fn delete_connection(&self, id: &str) -> ControlResult<()> {
        if self.store.get_connection(id)?.is_none() {
            return Err(ControlError::NotFound(format!(
                "connection not found: {id}"
            )));
        }
        let users: Vec<String> = self
            .store
            .list_groups()?
            .into_iter()
            .filter(|group| group.connection_id.as_deref() == Some(id))
            .map(|group| group.group_id().to_string())
            .collect();
        if !users.is_empty() {
            return Err(ControlError::Conflict(format!(
                "connection {id} is used by groups: {}",
                users.join(", ")
            )));
        }
        self.store.delete_connection(id)?;
        Ok(())
    }

    /// `POST /v1/groups`. Validates the request and, for an adapter group, the source. 409 when the id exists.
    pub async fn create_group(&self, req: GroupCreateRequest) -> ControlResult<GroupView> {
        if req.ordering_contract.len() > 1024 {
            return Err(ControlError::BadRequest(
                "ordering_contract too long".into(),
            ));
        }
        let mut req = req;
        if req.connection_id.is_some() && (req.total_records != 0 || req.payload_size != 0) {
            return Err(ControlError::BadRequest(
                "total_records and payload_size apply only to synthetic groups".into(),
            ));
        }
        let config = group_config_from_create(&req).map_err(ControlError::BadRequest)?;
        // Fast answer before validating the source. `insert_group` below is
        // what makes the id unique under concurrent creates.
        if self.store.get_group(&config.group_id)?.is_some() {
            return Err(StoreError::GroupExists(req.group_id).into());
        }
        let mut adapter_caps = None;
        if let Some(cid) = &req.connection_id {
            let connection = self
                .store
                .get_connection(cid)?
                .ok_or_else(|| ControlError::NotFound(format!("connection not found: {cid}")))?;
            let source_spec = req.source_spec.clone().ok_or_else(|| {
                ControlError::BadRequest(format!(
                    "{} connection requires source_spec",
                    connection.kind
                ))
            })?;
            let factory = self
                .supervisor
                .lock()
                .await
                .source_factory()
                .ok_or_else(|| {
                    ControlError::BadRequest("source factory is not installed".into())
                })?;
            if !factory.supports(&connection.kind) {
                return Err(ControlError::BadRequest(format!(
                    "unsupported connection kind {}",
                    connection.kind
                )));
            }
            adapter_caps = Some(factory.capabilities(&connection.kind, req.source_spec.as_ref()));
            let secret = open_secret(&self.key, &connection.sealed_secret)?;
            factory
                .validate(SourceOpen {
                    connection,
                    source_spec,
                    secret,
                    group_id: String::new(),
                    metrics: None,
                })
                .await
                .map_err(ControlError::BadRequest)?;
        } else if req.source_spec.is_some() {
            return Err(ControlError::BadRequest(
                "source_spec requires connection_id".into(),
            ));
        }
        if req.ordering_contract.is_empty() {
            req.ordering_contract = match &req.connection_id {
                None => "synthetic-u64".to_string(),
                Some(cid) => self
                    .store
                    .get_connection(cid)?
                    .map(|connection| connection.kind)
                    .unwrap_or_default(),
            };
        }
        let kind = match &req.connection_id {
            None => "synthetic".to_string(),
            Some(cid) => self
                .store
                .get_connection(cid)?
                .map(|c| c.kind)
                .unwrap_or_else(|| "unknown".into()),
        };
        let mode = req
            .consumption_mode
            .unwrap_or(crate::core::ConsumptionMode::BestEffort);
        let boundary = crate::core::contract_validate::resolve_boundary(
            &kind,
            req.total_records,
            mode,
            req.source_boundary.as_ref(),
            req.source_spec.as_ref(),
        )
        .map_err(|e| ControlError::BadRequest(e.0))?;
        let caps = adapter_caps.unwrap_or_else(|| {
            crate::core::contract_validate::capabilities_for(&kind, req.source_spec.as_ref())
        });
        let validated = crate::core::contract_validate::validate_contract_with(
            &kind,
            req.connection_id.as_deref(),
            req.source_spec.as_ref(),
            mode,
            boundary,
            &req.group_id,
            req.reconcile.as_ref(),
            caps,
        )
        .map_err(|e| {
            // Best-effort metric; lock contention should not hide the 400.
            if let Ok(sup) = self.supervisor.try_lock() {
                sup.observe()
                    .record_contract_validation_failure(&kind, mode.as_str());
            }
            ControlError::BadRequest(e.0)
        })?;
        let g = DurableGroup::create_with_run(
            Arc::clone(&self.store),
            config,
            req.ordering_contract.clone(),
            req.connection_id.clone(),
            req.source_spec.clone(),
            Some(validated.run),
        )?;
        drop(g);
        self.group_view_from_store(&req.group_id, false)
    }

    /// `GET /v1/groups`.
    pub async fn list_groups(&self) -> ControlResult<Vec<GroupView>> {
        let records = self.store.list_groups()?;
        let mut sup = self.supervisor.lock().await;
        sup.collect_finished();
        Ok(records
            .iter()
            .map(|rec| {
                let kind = connection_kind(self.store.as_ref(), rec);
                let caps = caps_for(
                    sup.source_factory().as_ref(),
                    &kind,
                    rec.source_spec.as_ref(),
                );
                group_view(rec, presence(&sup, rec.group_id()), caps)
            })
            .collect())
    }

    /// `GET /v1/groups/{id}`.
    pub async fn get_group(&self, id: &str) -> ControlResult<GroupView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let rec = self
            .store
            .get_group(&gid)?
            .ok_or_else(|| ControlError::NotFound(format!("group not found: {id}")))?;
        let mut sup = self.supervisor.lock().await;
        sup.collect_finished();
        let kind = connection_kind(self.store.as_ref(), &rec);
        Ok(group_view(
            &rec,
            presence(&sup, &gid),
            caps_for(
                sup.source_factory().as_ref(),
                &kind,
                rec.source_spec.as_ref(),
            ),
        ))
    }

    fn group_view_from_store(&self, id: &str, running: bool) -> ControlResult<GroupView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let rec = self
            .store
            .get_group(&gid)?
            .ok_or_else(|| ControlError::NotFound(format!("group not found: {id}")))?;
        let presence = if running {
            Presence::Running
        } else {
            Presence::Idle
        };
        let kind = connection_kind(self.store.as_ref(), &rec);
        let caps = self
            .supervisor
            .try_lock()
            .ok()
            .map(|sup| {
                caps_for(
                    sup.source_factory().as_ref(),
                    &kind,
                    rec.source_spec.as_ref(),
                )
            })
            .unwrap_or_else(|| {
                crate::core::contract_validate::capabilities_for(&kind, rec.source_spec.as_ref())
            });
        Ok(group_view(&rec, presence, caps))
    }

    /// `DELETE /v1/groups/{id}`. 409 while the group runs; removes its metrics.
    pub async fn delete_group(&self, id: &str) -> ControlResult<()> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        // Hold the supervisor across the check and the delete so a start
        // cannot slip in between and run a group whose record is gone.
        let mut supervisor = self.supervisor.lock().await;
        if supervisor.is_active(&gid) {
            return Err(ControlError::Conflict(format!(
                "group is running; pause it before delete: {id}"
            )));
        }
        supervisor.cancel_retry(&gid);
        if self.store.get_group(&gid)?.is_none() {
            return Err(ControlError::NotFound(format!("group not found: {id}")));
        }
        let adapter = self.adapter_label(&gid)?;
        self.store.delete_group(&gid)?;
        supervisor.observe().forget_group(gid.as_str(), &adapter);
        drop(supervisor);
        Ok(())
    }

    /// `POST /v1/groups/{id}/start`. Starting a running group is not an error.
    pub async fn start_group(&self, id: &str) -> ControlResult<GroupView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let plan = match self.supervisor.lock().await.plan_start(&gid) {
            Ok(plan) => Some(plan),
            Err(RuntimeError::GroupAlreadyRunning(_)) => None,
            Err(e) => return Err(e.into()),
        };
        if let Some(plan) = plan {
            // Opening the source may take seconds; other requests proceed.
            let opened = plan.open().await;
            self.supervisor.lock().await.finish_start(opened)?;
        }
        self.get_group(id).await
    }

    /// `POST /v1/groups/{id}/pause`. Saves progress and records `Stopped`. Cancels a pending restart.
    pub async fn pause_group(&self, id: &str) -> ControlResult<GroupView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let handle = self.supervisor.lock().await.begin_stop(&gid)?;
        if let Some(handle) = handle {
            handle.stop().await?;
            let join = self.supervisor.lock().await.finish_stop(&gid);
            if let Some(join) = join {
                let _ = join.await;
            }
        }
        self.get_group(id).await
    }

    /// `POST /v1/groups/{id}/resume`, the same as start.
    pub async fn resume_group(&self, id: &str) -> ControlResult<GroupView> {
        self.start_group(id).await
    }

    /// `POST /v1/groups/{id}/drain`. See [`GroupEngine::drain`](crate::core::GroupEngine::drain).
    pub async fn drain_group(&self, id: &str) -> ControlResult<GroupView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let handle = self
            .supervisor
            .lock()
            .await
            .get_handle(&gid)
            .ok_or_else(|| ControlError::Conflict(format!("group is not running: {id}")))?;
        handle.drain().await?;
        self.get_group(id).await
    }

    /// `GET /v1/groups/{id}/consumers`. Empty when the group is not running.
    pub async fn list_consumers(&self, id: &str) -> ControlResult<ConsumersView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let handle = self.supervisor.lock().await.get_handle(&gid);
        let (consumers, details) = match handle {
            Some(h) => {
                let snap = h.live_snapshot().await?;
                let ids = snap.consumers.iter().map(|c| c.to_string()).collect();
                let now = self.now_ms();
                let details = snap
                    .consumer_activity
                    .into_iter()
                    .map(|row| super::dto::ConsumerDetailView {
                        id: row.id.to_string(),
                        connected_since_ms: row.connected_since_ms,
                        inflight_records: row.inflight_records,
                        acked_total: row.acked_total,
                        ack_per_sec: crate::samples::per_sec(&row.ack_samples, now, 5_000),
                        last_ack_ms: row.last_ack_ms,
                    })
                    .collect();
                (ids, details)
            }
            None => (Vec::new(), Vec::new()),
        };
        Ok(ConsumersView {
            group_id: id.to_string(),
            consumers,
            details,
        })
    }

    /// `GET /v1/groups/{id}/diagnostics`.
    pub async fn diagnostics(&self, id: &str) -> ControlResult<DiagnosticsView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let rec = self
            .store
            .get_group(&gid)?
            .ok_or_else(|| ControlError::NotFound(format!("group not found: {id}")))?;
        let adapter = self.adapter_label(&gid)?;
        let (handle, outcome, observe, presence) = {
            let mut sup = self.supervisor.lock().await;
            sup.collect_finished();
            (
                sup.get_handle(&gid),
                sup.outcome(&gid),
                sup.observe(),
                presence(&sup, &gid),
            )
        };
        let counters = observe.counters(gid.as_str(), &adapter);
        let live = match handle {
            Some(handle) => handle.live_snapshot().await.ok(),
            None => None,
        };
        let running = live.is_some();
        let checkpoint_lag = live
            .as_ref()
            .map(|snap| (snap.buffer_records + snap.inflight_records) as u64)
            .unwrap_or(0);
        let committed_cursor = match &live {
            Some(snap) => snap.committed.clone(),
            None => self.store.load_checkpoint(&gid)?,
        };
        let epoch = self.store.get_reconcile_epoch(&gid)?;
        let waiting_for_consumer = live.as_ref().is_some_and(|snap| {
            rec.run.as_ref().is_some_and(|run| run.boundary.is_finite())
                && snap.consumers.is_empty()
        });
        let now = self.now_ms();
        let rates = observe.rates(gid.as_str(), now);
        let last_error = observe.last_error(gid.as_str());
        let (rows_left, rows_left_at_ms) = rows_left_for(
            &rec,
            &committed_cursor,
            observe.rows_left(gid.as_str()),
            now,
        );
        Ok(DiagnosticsView {
            group_id: id.to_string(),
            running,
            lifecycle: live
                .as_ref()
                .map(|snap| snap.lifecycle)
                .unwrap_or_else(|| view_lifecycle(rec.lifecycle, presence)),
            committed_cursor,
            fetched_cursor: live
                .as_ref()
                .map(|snap| snap.fetched.clone())
                .unwrap_or(None),
            buffer_records: live
                .as_ref()
                .map(|snap| snap.buffer_records as u64)
                .unwrap_or(0),
            buffer_bytes: live
                .as_ref()
                .map(|snap| snap.buffer_bytes as u64)
                .unwrap_or(0),
            inflight_records: live
                .as_ref()
                .map(|snap| snap.inflight_records as u64)
                .unwrap_or(0),
            consumers: live
                .map(|snap| {
                    snap.consumers
                        .into_iter()
                        .map(|consumer| consumer.to_string())
                        .collect()
                })
                .unwrap_or_default(),
            records_fetched: counters.records_fetched,
            records_delivered: counters.records_delivered,
            records_acked: counters.records_acked,
            records_replayed: counters.records_replayed,
            bytes: counters.bytes,
            checkpoint_lag,
            restarts: counters.restarts,
            consumer_disconnects: counters.consumer_disconnects,
            adapter_errors: counters.adapter_errors,
            last_stop_reason: outcome
                .as_ref()
                .and_then(|outcome| outcome.last_stop_reason.as_ref())
                .map(ToString::to_string),
            recovered: outcome.map(|outcome| outcome.recovered).unwrap_or(false),
            quarantine_count: Some(self.store.count_quarantine(&gid)?),
            reconcile_epoch_id: epoch.as_ref().map(|e| e.epoch_id),
            reconcile_rediscovered: epoch.as_ref().map(|e| e.rediscovered),
            late_beyond_window: epoch.as_ref().map(|e| e.late_beyond_window),
            dropped_bands: epoch.as_ref().map(|e| e.dropped_bands),
            ledger_entries: Some(match &epoch {
                Some(epoch) if epoch.ledger_rows > 0 || epoch.epoch_id > 0 => epoch.ledger_rows,
                _ => self.store.count_identity_ledger(&gid)?,
            }),
            reconcile_state: epoch.as_ref().map(|e| {
                if e.quota_exhausted {
                    "quota_exhausted".to_string()
                } else {
                    "active".to_string()
                }
            }),
            source_missing: epoch.as_ref().map(|e| e.source_missing),
            waiting_for_consumer,
            fetched_per_sec_5: rates.fetched_per_sec_5,
            fetched_per_sec_60: rates.fetched_per_sec_60,
            delivered_per_sec_5: rates.delivered_per_sec_5,
            delivered_per_sec_60: rates.delivered_per_sec_60,
            acked_per_sec_5: rates.acked_per_sec_5,
            acked_per_sec_60: rates.acked_per_sec_60,
            last_error_class: last_error.as_ref().map(|err| err.class.clone()),
            last_error_at_ms: last_error.as_ref().map(|err| err.at_ms),
            last_error_message: last_error.as_ref().map(|err| err.message.clone()),
            rows_left,
            rows_left_at_ms,
        })
    }

    /// `GET /v1/groups/{id}/quarantine`.
    ///
    /// `limit == None` returns every row and no cursor, matching v0.16.
    /// A limit is capped at 200. `after` is the opaque order key.
    pub async fn list_quarantine(
        &self,
        id: &str,
        after: Option<&str>,
        limit: Option<usize>,
    ) -> ControlResult<QuarantineListView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        if self.store.get_group(&gid)?.is_none() {
            return Err(ControlError::NotFound(format!("group not found: {id}")));
        }
        let limit = limit.map(|limit| limit.clamp(1, 200));
        let (entries, next) = self.store.list_quarantine_page(&gid, after, limit)?;
        Ok(QuarantineListView {
            group_id: id.to_string(),
            entries,
            next,
        })
    }

    /// `POST /v1/groups/{id}/quarantine/redrive`.
    pub async fn redrive(&self, id: &str, req: RedriveRequest) -> ControlResult<RedriveView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        if self.store.get_group(&gid)?.is_none() {
            return Err(ControlError::NotFound(format!("group not found: {id}")));
        }
        let identity: crate::core::OrderingValue = serde_json::from_value(req.identity.clone())
            .map_err(|_| ControlError::BadRequest("identity is not an ordering value".into()))?;
        let identity_json = crate::core::identity_key(&identity);
        let redriven = if let Some(handle) = self.supervisor.lock().await.get_handle(&gid) {
            handle
                .redrive(identity_json.clone(), req.dry_run)
                .await
                .map_err(ControlError::from)?
        } else {
            crate::store::DurableGroup::queue_stopped_redrive(
                self.store.as_ref(),
                &gid,
                &identity_json,
                req.dry_run,
                "api",
            )?
        };
        Ok(RedriveView {
            group_id: id.to_string(),
            identity,
            redriven,
        })
    }

    /// `POST /v1/groups/{id}/reconcile`.
    pub async fn reconcile(&self, id: &str, req: ReconcileRequest) -> ControlResult<ReconcileView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let group = self
            .store
            .get_group(&gid)?
            .ok_or_else(|| ControlError::NotFound(format!("group not found: {id}")))?;
        let run = group.run_or_legacy();
        if run.mode != crate::core::ConsumptionMode::Reconciled {
            return Err(ControlError::BadRequest(
                "reconcile requires consumption_mode=reconciled".into(),
            ));
        }
        let mut tick_requested = false;
        if !req.dry_run {
            if let Some(handle) = self.supervisor.lock().await.get_handle(&gid) {
                handle.reconcile_tick().await?;
                tick_requested = true;
            } else {
                return Err(ControlError::Conflict(
                    "group must be running to start a reconcile scan".into(),
                ));
            }
        }
        let epoch = self.store.get_reconcile_epoch(&gid)?;
        Ok(ReconcileView {
            group_id: id.to_string(),
            tick_requested,
            queued: tick_requested,
            epoch,
        })
    }

    /// The `adapter` metric label: the connection kind, or `synthetic`.
    fn adapter_label(&self, id: &GroupId) -> ControlResult<String> {
        let Some(rec) = self.store.get_group(id)? else {
            return Ok("unknown".into());
        };
        Ok(match &rec.connection_id {
            None => "synthetic".to_string(),
            Some(connection_id) => self
                .store
                .get_connection(connection_id)?
                .map(|connection| connection.kind)
                .unwrap_or_else(|| "unknown".to_string()),
        })
    }

    /// `GET /v1/groups/{id}/checkpoint`.
    pub async fn checkpoint(&self, id: &str) -> ControlResult<CheckpointView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        if self.store.get_group(&gid)?.is_none() {
            return Err(ControlError::NotFound(format!("group not found: {id}")));
        }
        let durable_cursor = self.store.load_checkpoint(&gid)?;
        let discovery_frontier = Some(self.store.load_discovery_frontier(&gid)?);
        let run = self.store.get_group(&gid)?.map(|g| g.run_or_legacy());
        let handle = self.supervisor.lock().await.get_handle(&gid);
        let live_cursor = match handle {
            Some(h) => Some(h.snapshot_cursor().await?),
            None => None,
        };
        Ok(CheckpointView {
            group_id: id.to_string(),
            durable_cursor,
            live_cursor,
            discovery_frontier,
            consumption_mode: run.as_ref().map(|r| r.mode),
            run_fingerprint: run.map(|r| r.fingerprint),
        })
    }

    /// Join a consumer and ack up to `acks` batches.
    #[cfg(test)]
    pub async fn advance_for_test(
        &self,
        id: &str,
        consumer: &str,
        acks: usize,
    ) -> ControlResult<()> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let cid = crate::core::ConsumerId::new(consumer)
            .map_err(|e| ControlError::BadRequest(e.to_string()))?;
        let handle = {
            let sup = self.supervisor.lock().await;
            sup.get_handle(&gid)
                .ok_or_else(|| ControlError::Conflict(format!("group is not running: {id}")))?
        };
        handle.join(cid.clone()).await?;
        let mut done = 0;
        for _ in 0..500 {
            if done >= acks {
                break;
            }
            match handle.assign(&cid).await {
                Ok(batch) => {
                    handle.ack(batch.id).await?;
                    done += 1;
                }
                Err(RuntimeError::Core(crate::core::CoreError::NoWork)) => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// `GET /v1/summary/groups`.
    ///
    /// `after` is an exclusive group id. `limit` defaults to 50 and is clamped
    /// to 1..=100. `query` is a case-insensitive substring of the group id.
    /// `attention_only` keeps rows the operator should look at. Attention
    /// sorts first, then the name. The unfiltered list is computed at most
    /// once per unix second, and concurrent misses share that computation.
    ///
    /// # Errors
    ///
    /// Store failures are [`ControlError::Store`].
    ///
    /// ```
    /// # tokio::runtime::Runtime::new().unwrap().block_on(async {
    /// use std::sync::Arc;
    /// use diavasi::control::ControlService;
    /// use diavasi::store::{RedbStore, StoreKey};
    /// let path = std::env::temp_dir().join(format!("diavasi-summary-{}.redb", std::process::id()));
    /// let _ = std::fs::remove_file(&path);
    /// let store = Arc::new(RedbStore::create(&path).unwrap());
    /// let key = StoreKey::from_hex(&"ab".repeat(32)).unwrap();
    /// let service = ControlService::new(store, key, "127.0.0.1:0");
    /// let page = service.group_summary(None, Some(1), None, false).await.unwrap();
    /// assert!(page.groups.is_empty());
    /// let _ = std::fs::remove_file(&path);
    /// # });
    /// ```
    pub async fn group_summary(
        &self,
        after: Option<&str>,
        limit: Option<usize>,
        query: Option<&str>,
        attention_only: bool,
    ) -> ControlResult<super::dto::GroupSummaryView> {
        let _flight = self.summary_flight.lock().await;
        let now = self.now_ms();
        let second = now / 1000;
        let cached = self
            .summary_cache
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .as_ref()
            .filter(|(at, _)| *at == second)
            .map(|(_, rows)| rows.clone());
        let rows = if let Some(rows) = cached {
            rows
        } else {
            let built = self.build_summary_rows(now).await?;
            self.summary_fills.fetch_add(1, Ordering::Relaxed);
            *self
                .summary_cache
                .lock()
                .unwrap_or_else(|err| err.into_inner()) = Some((second, built.clone()));
            built
        };
        let filtered: Vec<_> = rows
            .into_iter()
            .filter(|row| {
                query.is_none_or(|q| {
                    q.is_empty() || row.group_id.to_lowercase().contains(&q.to_lowercase())
                })
            })
            .filter(|row| !attention_only || row.attention)
            .collect();
        let running = filtered
            .iter()
            .filter(|row| row.lifecycle == GroupLifecycle::Running)
            .count() as u64;
        let delivered_per_sec = filtered.iter().map(|row| row.delivered_per_sec).sum();
        let acked_per_sec = filtered.iter().map(|row| row.ack_per_sec).sum();
        let checkpoint_lag = filtered.iter().map(|row| row.checkpoint_lag).sum();
        let quarantined = filtered.iter().map(|row| row.quarantine_count).sum();
        let total = filtered.len() as u64;
        let limit = limit.unwrap_or(50).clamp(1, 100);
        let mut passed = after.is_none();
        let mut page = Vec::new();
        for row in &filtered {
            if !passed {
                if after == Some(row.group_id.as_str()) {
                    passed = true;
                }
                continue;
            }
            page.push(row.clone());
            if page.len() > limit {
                break;
            }
        }
        if !passed {
            page.clear();
            for row in &filtered {
                if after.is_some_and(|cursor| row.group_id.as_str() <= cursor) {
                    continue;
                }
                page.push(row.clone());
                if page.len() > limit {
                    break;
                }
            }
        }
        let more = page.len() > limit;
        page.truncate(limit);
        let next = if more {
            page.last().map(|row| row.group_id.clone())
        } else {
            None
        };
        Ok(super::dto::GroupSummaryView {
            groups: page,
            next,
            running,
            total,
            delivered_per_sec,
            acked_per_sec,
            checkpoint_lag,
            quarantined,
        })
    }

    async fn build_summary_rows(
        &self,
        now: u64,
    ) -> ControlResult<Vec<super::dto::GroupSummaryRow>> {
        let ids: Vec<String> = self
            .store
            .list_groups()?
            .into_iter()
            .map(|group| group.group_id().to_string())
            .collect();
        let mut rows = Vec::new();
        for id in ids {
            let diag = self.diagnostics(&id).await?;
            let group = self.get_group(&id).await?;
            let age = diag.last_error_at_ms.map(|at| now.saturating_sub(at));
            let attention = diag.lifecycle == GroupLifecycle::Failed
                || group.run_outcome == Some(crate::core::RunOutcome::Failed)
                || diag.waiting_for_consumer
                || diag.quarantine_count.unwrap_or(0) > 0
                || age.is_some_and(|age| age <= 10 * 60 * 1000);
            let kind = self.adapter_label(&GroupId::new(&id).expect("listed id"))?;
            rows.push(super::dto::GroupSummaryRow {
                group_id: id,
                kind,
                connection_id: group.connection_id.clone(),
                mode: group.consumption_mode.map(|mode| mode.as_str().to_string()),
                provenance: group
                    .guarantee_provenance
                    .map(|prov| prov.as_str().to_string()),
                lifecycle: diag.lifecycle,
                run_outcome: group.run_outcome,
                waiting_for_consumer: diag.waiting_for_consumer,
                consumer_count: diag.consumers.len() as u64,
                buffered: diag.buffer_records,
                inflight: diag.inflight_records,
                ack_per_sec: diag.acked_per_sec_5,
                delivered_per_sec: diag.delivered_per_sec_5,
                checkpoint_lag: diag.checkpoint_lag,
                quarantine_count: diag.quarantine_count.unwrap_or(0),
                last_error_age_ms: age,
                attention,
                state: super::dto::operator_state(
                    diag.lifecycle,
                    group.run_outcome,
                    diag.waiting_for_consumer,
                )
                .to_string(),
            });
        }
        rows.sort_by(|a, b| {
            b.attention
                .cmp(&a.attention)
                .then_with(|| a.group_id.cmp(&b.group_id))
        });
        Ok(rows)
    }

    /// `GET /v1/groups/{id}/metrics`.
    pub async fn group_metrics(&self, id: &str) -> ControlResult<super::dto::GroupMetricsView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        if self.store.get_group(&gid)?.is_none() {
            return Err(ControlError::NotFound(format!("group not found: {id}")));
        }
        let samples = self
            .supervisor
            .lock()
            .await
            .observe()
            .group_samples(id, 200)
            .into_iter()
            .map(|(name, labels, value)| super::dto::MetricSampleView {
                name,
                labels,
                value,
            })
            .collect();
        Ok(super::dto::GroupMetricsView {
            group_id: id.to_string(),
            samples,
        })
    }

    /// `GET /v1/groups/{id}/reconcile/history`.
    pub fn reconcile_history(
        &self,
        id: &str,
        after: Option<&str>,
        limit: Option<usize>,
        newest_first: bool,
    ) -> ControlResult<super::dto::ReconcileHistoryView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        if self.store.get_group(&gid)?.is_none() {
            return Err(ControlError::NotFound(format!("group not found: {id}")));
        }
        let limit = limit.unwrap_or(50).clamp(1, 50);
        let (epochs, next) = self
            .store
            .list_reconcile_history(&gid, after, limit, newest_first)?;
        Ok(super::dto::ReconcileHistoryView {
            group_id: id.to_string(),
            epochs,
            next,
        })
    }

    /// `GET /v1/groups/{id}/redrive`.
    pub fn redrive_audit(
        &self,
        id: &str,
        after: Option<&str>,
        limit: Option<usize>,
        newest_first: bool,
    ) -> ControlResult<super::dto::RedriveAuditView> {
        let gid = GroupId::new(id).map_err(|e| ControlError::BadRequest(e.to_string()))?;
        if self.store.get_group(&gid)?.is_none() {
            return Err(ControlError::NotFound(format!("group not found: {id}")));
        }
        let limit = limit.unwrap_or(50).clamp(1, 200);
        let (entries, next) = self
            .store
            .list_redrive_audit(&gid, after, limit, newest_first)?;
        Ok(super::dto::RedriveAuditView {
            group_id: id.to_string(),
            entries,
            next,
        })
    }
}

fn rows_left_for(
    rec: &crate::store::GroupRecord,
    cursor: &crate::core::LogicalCursor,
    cached: Option<crate::samples::RowsLeftSample>,
    now_ms: u64,
) -> (Option<u64>, Option<u64>) {
    use crate::core::{ConsumptionMode, OrderingAtom, SourceBoundary};
    let Some(run) = rec.run.as_ref() else {
        return (None, None);
    };
    if run.mode != ConsumptionMode::Sealed || !run.boundary.is_finite() {
        return (None, None);
    }
    if let SourceBoundary::SyntheticTotal { total_records } = run.boundary {
        let done = cursor
            .as_ref()
            .and_then(|value| match value.atoms() {
                [OrderingAtom::U64(n)] => Some(*n),
                _ => None,
            })
            .unwrap_or(0);
        return (Some(total_records.saturating_sub(done)), Some(now_ms));
    }
    match cached {
        Some(sample) => (sample.value, Some(sample.at_ms)),
        None => (None, None),
    }
}

#[cfg(test)]
fn split_metric(head: &str) -> (String, Vec<(String, String)>) {
    let Some(brace) = head.find('{') else {
        return (head.to_string(), Vec::new());
    };
    let name = head[..brace].to_string();
    let body = head[brace + 1..].trim_end_matches('}');
    let mut labels = Vec::new();
    for part in body.split(',') {
        let Some((key, value)) = part.split_once('=') else {
            continue;
        };
        let value = value.trim().trim_matches('"').to_string();
        labels.push((key.trim().to_string(), value));
    }
    (name, labels)
}

fn connection_view(rec: &ConnectionRecord, groups: Vec<String>) -> ConnectionView {
    ConnectionView {
        id: rec.id.clone(),
        kind: rec.kind.clone(),
        config_json: rec.config_json.clone(),
        secret_sealed: true,
        groups,
    }
}

/// Where a group is, as the supervisor sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Presence {
    Running,
    /// Failed and waiting for its next restart.
    Retrying,
    Idle,
}

fn presence(sup: &GroupSupervisor<RedbStore>, id: &GroupId) -> Presence {
    if sup.is_active(id) {
        Presence::Running
    } else if sup.is_retrying(id) {
        Presence::Retrying
    } else {
        Presence::Idle
    }
}

/// The lifecycle to report, so it agrees with `running`. The owner records
/// `Running` or `Draining` when it starts or drains; until then, and after a
/// process restart, the stored value can lag the supervisor.
fn view_lifecycle(stored: GroupLifecycle, presence: Presence) -> GroupLifecycle {
    match presence {
        Presence::Running if stored == GroupLifecycle::Draining => GroupLifecycle::Draining,
        Presence::Running => GroupLifecycle::Running,
        Presence::Retrying => GroupLifecycle::Recovering,
        Presence::Idle => match stored {
            GroupLifecycle::Running
            | GroupLifecycle::Draining
            | GroupLifecycle::Starting
            | GroupLifecycle::Recovering => GroupLifecycle::Stopped,
            other => other,
        },
    }
}

fn connection_kind(
    store: &impl crate::store::StateStore,
    rec: &crate::store::GroupRecord,
) -> String {
    match &rec.connection_id {
        None => "synthetic".into(),
        Some(id) => store
            .get_connection(id)
            .ok()
            .flatten()
            .map(|connection| connection.kind)
            .unwrap_or_else(|| "unknown".into()),
    }
}

fn caps_for(
    factory: Option<&Arc<dyn SourceFactory>>,
    kind: &str,
    source_spec: Option<&serde_json::Value>,
) -> crate::core::SourceCapabilities {
    match factory {
        Some(factory) if factory.supports(kind) => factory.capabilities(kind, source_spec),
        _ => crate::core::contract_validate::capabilities_for(kind, source_spec),
    }
}

fn group_view(
    rec: &crate::store::GroupRecord,
    presence: Presence,
    caps: crate::core::SourceCapabilities,
) -> GroupView {
    let run = rec.run_or_legacy();
    let mut view = GroupView {
        group_id: rec.group_id().as_str().to_string(),
        total_records: rec.config.total_records,
        payload_size: rec.config.payload_size,
        max_buffer_records: rec.config.max_buffer_records,
        max_buffer_bytes: rec.config.max_buffer_bytes,
        batch_max_records: rec.config.batch_max_records,
        batch_timeout_ms: rec.config.batch_timeout.as_millis() as u64,
        ordering_contract: rec.ordering_contract.clone(),
        connection_id: rec.connection_id.clone(),
        lifecycle: view_lifecycle(rec.lifecycle, presence),
        next_batch_id: rec.next_batch_id,
        running: presence == Presence::Running,
        consumption_mode: None,
        guarantee_provenance: None,
        source_boundary: None,
        run_fingerprint: None,
        run_outcome: None,
        run_id: None,
        reconcile: None,
        capabilities: None,
        waiting_for_consumer: false,
        state: String::new(),
    };
    super::dto::apply_run_to_view(&mut view, &run);
    view.state = super::operator_state(view.lifecycle, view.run_outcome, view.waiting_for_consumer)
        .to_string();
    view.capabilities = Some(CapabilityView {
        best_effort: caps.best_effort,
        monotonic: caps.monotonic,
        sealed: caps.sealed,
        reconciled: caps.reconciled,
        source_mode: rec
            .source_spec
            .as_ref()
            .and_then(|spec| spec.get("mode"))
            .and_then(|value| value.as_str())
            .map(str::to_string),
    });
    view
}

fn validate_connection_create(req: &ConnectionCreateRequest) -> ControlResult<()> {
    super::dto::check_id("connection id", &req.id).map_err(ControlError::BadRequest)?;
    if req.kind.is_empty() || req.kind.len() > 64 {
        return Err(ControlError::BadRequest("invalid connection kind".into()));
    }
    if (req.secret.is_empty() && req.kind != "s3" && req.kind != "file")
        || req.secret.len() > MAX_SECRET_BYTES
    {
        return Err(ControlError::BadRequest("invalid secret length".into()));
    }
    let cfg_bytes = serde_json::to_vec(&req.config_json)
        .map_err(|e| ControlError::BadRequest(e.to_string()))?;
    if cfg_bytes.len() > MAX_CONFIG_JSON_BYTES {
        return Err(ControlError::BadRequest("config_json too large".into()));
    }
    Ok(())
}

#[cfg(test)]
mod metric_split {
    use super::split_metric;

    #[test]
    fn labels_and_a_bare_token() {
        assert_eq!(split_metric("plain"), ("plain".into(), Vec::new()));
        let (name, labels) = split_metric("m{group_id=\"g\",bare,adapter=\"pg\"}");
        assert_eq!(name, "m");
        assert_eq!(
            labels,
            vec![
                ("group_id".into(), "g".into()),
                ("adapter".into(), "pg".into())
            ]
        );
    }
}
