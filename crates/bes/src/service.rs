//! Build Event Service (`google.devtools.build.v1.PublishBuildEvent`).
//!
//! Receives the build tool event stream Bazel publishes with `--bes_backend`,
//! hands every BEP event to [`BesStorage`] and acknowledges each one.
//!
//! With a [`Journal`] (an S3 bucket configured) an event is acknowledged
//! only once the segment holding it is in S3, in batches of up to
//! `FERRIS_BES_JOURNAL_FLUSH_MS`: Bazel resends whatever was not acknowledged,
//! so the next leader loses nothing a crash interrupted. Only the leader
//! takes streams; at shutdown each stream ends with `UNAVAILABLE`, so Bazel
//! resends its unacknowledged events to the next leader.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, error, info, warn};

use crate::config::is_invocation_id;
use crate::github_status::{NATIVE_CI_RUN_ID_MIN, NATIVE_CI_SOURCE_KEY, NATIVE_CI_SOURCE_VALUE};
use crate::journal::{encode_entry, Entry, Journal, Offer};
use crate::storage::{prost_timestamp_to_datetime, BesStorage};
use rbe_core::principal::{NativeCiIdentity, Principal};
use rbe_core::role::Role;
use rbe_core::tenant::{request_membership, Membership, Tenant};
use rbe_proto::build::bazel::build_event_stream::{
    build_event::Payload as BazelPayload, build_event_id, BuildEvent as BazelBuildEvent,
    BuildEventId, BuildMetadata as BazelBuildMetadata,
};
use rbe_proto::google::devtools::build::v1::publish_build_event_server::{
    PublishBuildEvent, PublishBuildEventServer,
};
use rbe_proto::google::devtools::build::v1::{
    build_event::Event, BuildEvent as BesBuildEvent, OrderedBuildEvent,
    PublishBuildToolEventStreamRequest, PublishBuildToolEventStreamResponse,
    PublishLifecycleEventRequest,
};

/// Message size limit, in bytes, when `FERRIS_MAX_GRPC_MSG_SIZE` is unset.
const DEFAULT_MAX_GRPC_MESSAGE_BYTES: usize = 100 * 1024 * 1024;

/// A batch this large is flushed without waiting for the interval.
const MAX_SEGMENT_BYTES: usize = 4 << 20;

type AckSender = mpsc::UnboundedSender<Result<PublishBuildToolEventStreamResponse, Status>>;

/// Live kill switch predicate rejecting disabled tenants.
type TenantDisabledFn = Arc<dyn Fn(&Tenant) -> bool + Send + Sync>;

/// BES gRPC service.
#[derive(Clone)]
pub struct BesService {
    storage: BesStorage,
    role: Role,
    journal: Option<Arc<Journal>>,
    flush_every: Duration,
    tenant_disabled: Option<TenantDisabledFn>,
}

impl std::fmt::Debug for BesService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BesService")
            .field("journaled", &self.journal.is_some())
            .field("flush_every", &self.flush_every)
            .finish()
    }
}

impl BesService {
    /// Creates a BES service backed by `storage`.
    pub fn new(storage: BesStorage) -> Self {
        Self {
            storage,
            role: Role::standalone(),
            journal: None,
            flush_every: Duration::from_secs(1),
            tenant_disabled: None,
        }
    }

    /// Rejects BES streams for any tenant disabled by the live kill switch.
    pub fn with_tenant_disabled(mut self, check: TenantDisabledFn) -> Self {
        self.tenant_disabled = Some(check);
        self
    }

    /// Takes streams only while `role` leads, and ends them when it closes.
    pub fn with_role(mut self, role: Role) -> Self {
        self.role = role;
        self
    }

    /// Acknowledges events only once `journal` holds them, flushing every
    /// `flush_every`.
    pub fn with_journal(mut self, journal: Arc<Journal>, flush_every: Duration) -> Self {
        self.journal = Some(journal);
        self.flush_every = flush_every;
        self
    }

    /// The Tonic server for this service, with encoding and decoding limits
    /// taken from `FERRIS_MAX_GRPC_MSG_SIZE`.
    pub fn into_service(self) -> PublishBuildEventServer<Self> {
        let max_msg_size =
            rbe_core::env::parsed_or("FERRIS_MAX_GRPC_MSG_SIZE", DEFAULT_MAX_GRPC_MESSAGE_BYTES);
        self.into_service_with_max_msg_size(max_msg_size)
    }

    /// The Tonic server for local mode using [`DEFAULT_MAX_GRPC_MESSAGE_BYTES`]
    /// without reading `FERRIS_MAX_GRPC_MSG_SIZE`.
    pub fn into_local_service(self) -> PublishBuildEventServer<Self> {
        self.into_service_with_max_msg_size(DEFAULT_MAX_GRPC_MESSAGE_BYTES)
    }

    fn into_service_with_max_msg_size(self, max_msg_size: usize) -> PublishBuildEventServer<Self> {
        PublishBuildEventServer::new(self)
            .max_decoding_message_size(max_msg_size)
            .max_encoding_message_size(max_msg_size)
    }
}

#[tonic::async_trait]
impl PublishBuildEvent for BesService {
    type PublishBuildToolEventStreamStream = Pin<
        Box<
            dyn Stream<Item = Result<PublishBuildToolEventStreamResponse, Status>> + Send + 'static,
        >,
    >;

    /// Consumes a build tool event stream and acknowledges every event, in
    /// order, including those it cannot decode or does not store.
    ///
    /// Bazel retries the stream when an acknowledgement is missing and
    /// aspect-cli resends every unacknowledged event, so no ACK may be
    /// dropped. The ACK channel is therefore unbounded: reading the next
    /// event never waits on the client draining ACKs.
    async fn publish_build_tool_event_stream(
        &self,
        request: Request<Streaming<PublishBuildToolEventStreamRequest>>,
    ) -> Result<Response<Self::PublishBuildToolEventStreamStream>, Status> {
        self.role.require_leader()?;
        let tenancy = StreamTenant::new(request_membership(&request), self.tenant_disabled.clone());
        let native_ci = request
            .extensions()
            .get::<Principal>()
            .and_then(|principal| principal.native_ci.clone());
        let stream = request.into_inner();
        info!("BES PublishBuildToolEventStream started");

        let (ack_tx, ack_rx) =
            mpsc::unbounded_channel::<Result<PublishBuildToolEventStreamResponse, Status>>();
        let storage = self.storage.clone();
        let role = self.role.clone();
        match self.journal.clone() {
            Some(journal) => {
                let flush_every = self.flush_every;
                tokio::spawn(async move {
                    journaled(
                        stream,
                        storage,
                        journal,
                        role,
                        flush_every,
                        tenancy,
                        native_ci,
                        ack_tx,
                    )
                    .await
                });
            }
            None => {
                tokio::spawn(async move {
                    unjournaled(stream, storage, role, tenancy, native_ci, ack_tx).await
                });
            }
        }

        Ok(Response::new(Box::pin(UnboundedReceiverStream::new(
            ack_rx,
        ))))
    }

    /// Accepts a lifecycle event without persisting it. Build state is derived
    /// entirely from the build tool event stream.
    async fn publish_lifecycle_event(
        &self,
        request: Request<PublishLifecycleEventRequest>,
    ) -> Result<Response<()>, Status> {
        if let Ok(tenant) = request_membership(&request).resolve(&request.get_ref().project_id) {
            self.storage.record_tenant_bes_request(&tenant);
        }
        debug!("BES PublishLifecycleEvent received (no-op)");
        Ok(Response::new(()))
    }
}

/// Prefix of the `project_id` a leader journals: the tenant it resolved for
/// the stream, which a follower replaying the journal trusts. Any other
/// `project_id`, as Bazel's own `--bes_instance_name` in a segment an older
/// leader wrote, is the shared namespace.
const JOURNALED_TENANT_PREFIX: &str = "ferrisrbe-tenant/";

/// The tenant a journaled message names in its `project_id`.
pub(crate) fn journaled_tenant(project_id: &str) -> Tenant {
    project_id
        .strip_prefix(JOURNALED_TENANT_PREFIX)
        .and_then(Tenant::parse)
        .unwrap_or_default()
}

/// The tenant one stream publishes for: resolved from the `project_id`
/// (`--bes_instance_name`) of its first message against the caller's
/// membership, then bound to each invocation the stream feeds.
pub(crate) struct StreamTenant {
    membership: Membership,
    tenant: Option<Tenant>,
    tenant_disabled: Option<TenantDisabledFn>,
}

impl StreamTenant {
    fn new(membership: Membership, tenant_disabled: Option<TenantDisabledFn>) -> Self {
        Self {
            membership,
            tenant: None,
            tenant_disabled,
        }
    }

    /// The stream's tenant, binding `invocation_id` to it when `watch` has
    /// not seen that invocation yet; the status to end the stream with
    /// otherwise.
    async fn admit(
        &mut self,
        storage: &BesStorage,
        watch: &StreamWatch,
        invocation_id: &str,
        project_id: &str,
    ) -> Result<Tenant, Status> {
        let newly_resolved = self.tenant.is_none();
        let tenant = match &self.tenant {
            Some(tenant) => tenant.clone(),
            None => {
                let tenant = self.membership.resolve(project_id)?;
                self.tenant = Some(tenant.clone());
                tenant
            }
        };
        if self
            .tenant_disabled
            .as_ref()
            .is_some_and(|disabled| disabled(&tenant))
        {
            return Err(Status::permission_denied(format!(
                "tenant {tenant} is disabled by kill switch"
            )));
        }
        if watch.invocation_id.as_deref() != Some(invocation_id) {
            if let Err(owner) = storage.claim_tenant(invocation_id, &tenant).await {
                warn!(
                    "Refusing BES stream of {} for tenant {}: the build belongs to {:?}",
                    invocation_id, tenant, owner
                );
                return Err(Status::permission_denied(format!(
                    "build {invocation_id} belongs to another tenant"
                )));
            }
        }
        if newly_resolved {
            storage.record_tenant_bes_request(&tenant);
        }
        Ok(tenant)
    }
}

/// The ordered event of a message and its invocation, or why the stream
/// must end.
fn ordered_event(
    message: &PublishBuildToolEventStreamRequest,
) -> Option<Result<(OrderedBuildEvent, String), Status>> {
    let event = message.ordered_build_event.clone()?;
    let invocation_id = event
        .stream_id
        .as_ref()
        .map(|s| s.invocation_id.clone())
        .unwrap_or_default();
    if !is_invocation_id(&invocation_id) {
        warn!("Refusing BES stream of invocation {:?}", invocation_id);
        return Some(Err(Status::invalid_argument(format!(
            "invalid invocation_id {invocation_id:?}"
        ))));
    }
    debug!(
        "BES event invocation={} sequence={}",
        invocation_id, event.sequence_number
    );
    Some(Ok((event, invocation_id)))
}

/// The invocation one stream feeds, and whether the stream finished it; a
/// stream that ends otherwise tells the storage, which closes the build if
/// Bazel does not resume it.
struct StreamWatch {
    storage: BesStorage,
    invocation_id: Option<String>,
    finished: bool,
}

impl StreamWatch {
    fn new(storage: &BesStorage) -> Self {
        Self {
            storage: storage.clone(),
            invocation_id: None,
            finished: false,
        }
    }

    fn saw(&mut self, invocation_id: &str, event: &OrderedBuildEvent) {
        if self.invocation_id.as_deref() != Some(invocation_id) {
            if let Some(previous) = self.invocation_id.take() {
                self.storage.stream_detached(&previous);
            }
            self.storage.stream_resumed(invocation_id);
            self.invocation_id = Some(invocation_id.to_string());
        }
        self.finished |= matches!(classify(event), ToolEvent::StreamFinished);
    }

    fn ended(self) {
        if let (Some(invocation_id), false) = (&self.invocation_id, self.finished) {
            self.storage.stream_ended(invocation_id);
        }
    }
}

impl Drop for StreamWatch {
    fn drop(&mut self) {
        if let Some(invocation_id) = &self.invocation_id {
            self.storage.stream_detached(invocation_id);
        }
    }
}

fn ack_of(event: &OrderedBuildEvent) -> PublishBuildToolEventStreamResponse {
    PublishBuildToolEventStreamResponse {
        stream_id: event.stream_id.clone(),
        sequence_number: event.sequence_number,
    }
}

/// Mutates `ordered` in place before `events.jsonl` persistence and journaling:
///
/// - For an authenticated `ferris_ci_v1` stream (`Some(ci)`), overwrites
///   `GITHUB_RUN_ID`, `GITHUB_RUN_ATTEMPT`, `JOB_NAME`, `JOB_NAME_EXPLICIT`,
///   and `FERRIS_CI_SOURCE=native` on any `BuildMetadata` payload from the
///   signed token claims.
/// - For every other stream (`None`), strips `FERRIS_CI_SOURCE` and any
///   `GITHUB_RUN_ID >= NATIVE_CI_RUN_ID_MIN` so neither `events.jsonl` nor
///   `summary_from_event_log` after restart/failover ever records spoofed
///   native CI metadata.
fn stamp_ordered_event(ordered: &mut OrderedBuildEvent, native_ci: Option<&NativeCiIdentity>) {
    let Some(bes_event) = ordered.event.as_mut() else {
        return;
    };
    let Some(Event::BazelEvent(any)) = bes_event.event.as_mut() else {
        return;
    };
    if !(any.type_url.ends_with("/build_event_stream.BuildEvent") || any.type_url.is_empty()) {
        return;
    }
    let Ok(mut decoded) = BazelBuildEvent::decode(any.value.as_ref()) else {
        return;
    };
    let Some(BazelPayload::BuildMetadata(meta)) = decoded.payload.as_mut() else {
        return;
    };
    let mutated = match native_ci {
        Some(ci) => {
            apply_native_ci_metadata(&mut meta.metadata, ci);
            true
        }
        None => {
            let removed_source = meta.metadata.remove(NATIVE_CI_SOURCE_KEY).is_some();
            let spoofed_run_id = meta
                .metadata
                .get("GITHUB_RUN_ID")
                .and_then(|value| value.trim().parse::<u64>().ok())
                .is_some_and(|id| id >= NATIVE_CI_RUN_ID_MIN);
            let removed_run_id = if spoofed_run_id {
                meta.metadata.remove("GITHUB_RUN_ID").is_some()
            } else {
                false
            };
            removed_source || removed_run_id
        }
    };
    if mutated {
        any.value = decoded.encode_to_vec();
    }
}

fn apply_native_ci_metadata(metadata: &mut HashMap<String, String>, ci: &NativeCiIdentity) {
    metadata.insert("GITHUB_RUN_ID".to_string(), ci.run_id.to_string());
    metadata.insert("GITHUB_RUN_ATTEMPT".to_string(), ci.attempt.to_string());
    metadata.insert("JOB_NAME".to_string(), ci.job_name.clone());
    metadata.insert("JOB_NAME_EXPLICIT".to_string(), "true".to_string());
    metadata.insert(
        NATIVE_CI_SOURCE_KEY.to_string(),
        NATIVE_CI_SOURCE_VALUE.to_string(),
    );
}

/// Builds a synthetic sequence-0 `BuildMetadata` ordered event stamped from a
/// verified `ferris_ci_v1` identity so streams that omit `BuildMetadata` (for
/// example `bazel --nobazelrc`) still record authoritative metadata in
/// `events.jsonl` and the BES journal.
fn synthetic_native_ci_event(
    template: &OrderedBuildEvent,
    ci: &NativeCiIdentity,
) -> OrderedBuildEvent {
    let mut metadata = HashMap::new();
    apply_native_ci_metadata(&mut metadata, ci);
    let bazel_event = BazelBuildEvent {
        id: Some(BuildEventId {
            id: Some(build_event_id::Id::BuildMetadata(
                build_event_id::BuildMetadataId {},
            )),
        }),
        payload: Some(BazelPayload::BuildMetadata(BazelBuildMetadata { metadata })),
        ..Default::default()
    };
    OrderedBuildEvent {
        stream_id: template.stream_id.clone(),
        sequence_number: 0,
        event: Some(BesBuildEvent {
            event: Some(Event::BazelEvent(prost_types::Any {
                type_url: "type.googleapis.com/build_event_stream.BuildEvent".to_string(),
                value: bazel_event.encode_to_vec(),
            })),
            ..Default::default()
        }),
    }
}

/// Applies and acknowledges each event as it arrives: no S3 to wait for.
async fn unjournaled(
    mut stream: Streaming<PublishBuildToolEventStreamRequest>,
    storage: BesStorage,
    role: Role,
    mut tenancy: StreamTenant,
    native_ci: Option<NativeCiIdentity>,
    ack_tx: AckSender,
) {
    let mut watch = StreamWatch::new(&storage);
    let mut stamped_invocations = HashSet::new();
    loop {
        let message = tokio::select! {
            () = role.closed() => {
                let _ = ack_tx.send(Err(Role::closed_status()));
                return;
            }
            message = stream.message() => match message {
                Ok(Some(message)) => message,
                _ => return watch.ended(),
            },
        };
        let (mut event, invocation_id) = match ordered_event(&message) {
            None => continue,
            Some(Ok(parsed)) => parsed,
            Some(Err(status)) => {
                let _ = ack_tx.send(Err(status));
                return watch.ended();
            }
        };
        if let Err(status) = tenancy
            .admit(&storage, &watch, &invocation_id, &message.project_id)
            .await
        {
            let _ = ack_tx.send(Err(status));
            return watch.ended();
        }
        watch.saw(&invocation_id, &event);
        if let Some(ci) = native_ci.as_ref() {
            if stamped_invocations.insert(invocation_id.clone())
                && !storage.has_live_state(&invocation_id)
            {
                let synthetic = synthetic_native_ci_event(&event, ci);
                apply_event(&storage, &invocation_id, &synthetic).await;
            }
        }
        stamp_ordered_event(&mut event, native_ci.as_ref());
        apply_event(&storage, &invocation_id, &event).await;
        let _ = ack_tx.send(Ok(ack_of(&event)));
    }
}

/// The events of one stream since its last flush.
#[derive(Default)]
struct Batch {
    invocation_id: String,
    first: Option<i64>,
    last: i64,
    body: BytesMut,
    acks: Vec<PublishBuildToolEventStreamResponse>,
}

impl Batch {
    fn is_empty(&self) -> bool {
        self.acks.is_empty()
    }
}

/// Writes the batch's segment, then releases its acknowledgements. On a
/// failed write the batch is kept for the next attempt and nothing is
/// acknowledged.
async fn flush(journal: &Journal, batch: &mut Batch, ack_tx: &AckSender) -> bool {
    if let Some(first) = batch.first {
        let body = batch.body.clone().freeze();
        if let Err(e) = journal
            .write(&batch.invocation_id, first, batch.last, body)
            .await
        {
            warn!(
                "BES journal write for {} failed, retrying: {}",
                batch.invocation_id, e
            );
            return false;
        }
    }
    for ack in batch.acks.drain(..) {
        let _ = ack_tx.send(Ok(ack));
    }
    batch.first = None;
    batch.body.clear();
    true
}

/// Applies each event, journals it and acknowledges it once its segment is
/// in S3.
#[allow(clippy::too_many_arguments)]
async fn journaled(
    mut stream: Streaming<PublishBuildToolEventStreamRequest>,
    storage: BesStorage,
    journal: Arc<Journal>,
    role: Role,
    flush_every: Duration,
    mut tenancy: StreamTenant,
    native_ci: Option<NativeCiIdentity>,
    ack_tx: AckSender,
) {
    let mut watch = StreamWatch::new(&storage);
    let mut batch = Batch::default();
    let mut ticker = tokio::time::interval(flush_every);
    ticker.reset();
    loop {
        let message = tokio::select! {
            () = role.closed() => {
                let _ = ack_tx.send(Err(Role::closed_status()));
                return;
            }
            _ = ticker.tick() => {
                if !batch.is_empty() {
                    flush(&journal, &mut batch, &ack_tx).await;
                }
                continue;
            }
            message = stream.message() => match message {
                Ok(Some(message)) => message,
                _ => {
                    if batch.first.is_some() {
                        flush(&journal, &mut batch, &ack_tx).await;
                    }
                    return watch.ended();
                }
            },
        };
        let (mut event, invocation_id) = match ordered_event(&message) {
            None => continue,
            Some(Ok(parsed)) => parsed,
            Some(Err(status)) => {
                let _ = ack_tx.send(Err(status));
                return watch.ended();
            }
        };
        let tenant = match tenancy
            .admit(&storage, &watch, &invocation_id, &message.project_id)
            .await
        {
            Ok(tenant) => tenant,
            Err(status) => {
                let _ = ack_tx.send(Err(status));
                return watch.ended();
            }
        };
        stamp_ordered_event(&mut event, native_ci.as_ref());
        let mut message = message;
        message.ordered_build_event = Some(event.clone());
        message.project_id = format!("{JOURNALED_TENANT_PREFIX}{}", tenant.as_str());
        let preamble = (event.sequence_number == 1)
            .then(|| {
                native_ci
                    .as_ref()
                    .map(|ci| synthetic_native_ci_event(&event, ci))
            })
            .flatten();
        if !batch.is_empty() && batch.invocation_id != invocation_id {
            flush(&journal, &mut batch, &ack_tx).await;
        }
        batch.invocation_id.clone_from(&invocation_id);

        let mut offer = journal
            .offer_with_preamble(&invocation_id, preamble.as_ref(), &event)
            .await;
        if offer == Offer::Gap {
            if let Err(e) = journal.fill(&invocation_id).await {
                warn!("BES journal: reading {} back failed: {}", invocation_id, e);
            }
            offer = journal
                .offer_with_preamble(&invocation_id, preamble.as_ref(), &event)
                .await;
        }
        watch.saw(&invocation_id, &event);
        let finished = matches!(classify(&event), ToolEvent::StreamFinished);
        match offer {
            Offer::Gap => {
                warn!(
                    "BES stream of {} resumes at {} past what the journal holds",
                    invocation_id, event.sequence_number
                );
                let _ = ack_tx.send(Err(Status::unavailable(format!(
                    "events of {invocation_id} before {} are not in the journal yet",
                    event.sequence_number
                ))));
                return watch.ended();
            }
            Offer::Durable => batch.acks.push(ack_of(&event)),
            Offer::Journal => {
                if let Some(annex) = storage.take_annex(&invocation_id) {
                    encode_entry(&Entry::Annex(annex), &mut batch.body);
                }
                if let Some(synthetic) = preamble {
                    let synthetic_request = PublishBuildToolEventStreamRequest {
                        ordered_build_event: Some(synthetic),
                        project_id: message.project_id.clone(),
                        ..Default::default()
                    };
                    encode_entry(&Entry::Event(Box::new(synthetic_request)), &mut batch.body);
                }
                encode_entry(&Entry::Event(Box::new(message)), &mut batch.body);
                batch.first.get_or_insert(event.sequence_number);
                batch.last = event.sequence_number;
                batch.acks.push(ack_of(&event));
            }
        }
        if finished || batch.body.len() >= MAX_SEGMENT_BYTES {
            flush(&journal, &mut batch, &ack_tx).await;
        }
    }
}

/// Applies one ordered event to `storage`, logging what it drops.
pub(crate) async fn apply_event(
    storage: &BesStorage,
    invocation_id: &str,
    ordered: &OrderedBuildEvent,
) {
    let sequence_number = ordered.sequence_number;
    let sent_at = ordered
        .event
        .as_ref()
        .and_then(|event| event.event_time.as_ref())
        .map(prost_timestamp_to_datetime);
    match classify(ordered) {
        ToolEvent::Bazel(event) => {
            if let Err(e) = storage
                .store_event_with_sequence(invocation_id, *event, Some(sequence_number))
                .await
            {
                error!("Failed to store BES event: {}", e);
            }
        }
        ToolEvent::StreamFinished => finalize(storage, invocation_id).await,
        ToolEvent::Undecodable(reason) => {
            warn!(
                "Dropping BES event {} of invocation {}: {}",
                sequence_number, invocation_id, reason
            );
        }
        ToolEvent::Ignored => {}
    }
    if let Some(at) = sent_at {
        storage.record_event_time(invocation_id, at);
    }
}

/// What one message of the build tool event stream carries.
pub(crate) enum ToolEvent {
    /// A decoded BEP event.
    Bazel(Box<BazelBuildEvent>),
    /// The end of the invocation's stream.
    StreamFinished,
    /// A BEP payload that could not be decoded, with the reason.
    Undecodable(String),
    /// A message with no BEP content.
    Ignored,
}

/// Marks the invocation complete in storage, logging the outcome.
async fn finalize(storage: &BesStorage, invocation_id: &str) {
    match storage.finalize(invocation_id).await {
        Ok(()) => info!("BES invocation {} finalized", invocation_id),
        Err(e) => error!("Failed to finalize BES invocation {}: {}", invocation_id, e),
    }
}

/// Classifies one ordered event. Bazel wraps each BEP event as a
/// `google.protobuf.Any` in `bazel_event` and closes the tool stream with a
/// `component_stream_finished` message.
pub(crate) fn classify(ordered: &OrderedBuildEvent) -> ToolEvent {
    let Some(bes_event) = ordered.event.as_ref() else {
        return ToolEvent::Ignored;
    };
    match &bes_event.event {
        Some(Event::BazelEvent(any)) => {
            if !(any.type_url.ends_with("/build_event_stream.BuildEvent")
                || any.type_url.is_empty())
            {
                return ToolEvent::Undecodable(format!("unexpected type_url {}", any.type_url));
            }
            match BazelBuildEvent::decode(any.value.as_ref()) {
                Ok(event) => ToolEvent::Bazel(Box::new(event)),
                Err(e) => ToolEvent::Undecodable(format!("build_event_stream.BuildEvent: {}", e)),
            }
        }
        Some(Event::ComponentStreamFinished(_)) => ToolEvent::StreamFinished,
        Some(other) => {
            debug!("Ignoring non-BEP tool event: {:?}", other);
            ToolEvent::Ignored
        }
        None => ToolEvent::Ignored,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn followers_trust_only_the_tenant_a_leader_journaled() {
        assert_eq!(journaled_tenant("ferrisrbe-tenant/acme").as_str(), "acme");
        assert!(journaled_tenant("ferrisrbe-tenant/").is_shared());
        assert!(
            journaled_tenant("acme").is_shared(),
            "Bazel's own --bes_instance_name"
        );
        assert!(journaled_tenant("ferrisrbe-tenant/Not/A/Tenant").is_shared());
        assert!(journaled_tenant("").is_shared());
    }

    use crate::archive::Archive;
    use crate::config::BesConfig;
    use futures::TryStreamExt;
    use object_store::{memory::InMemory, path::Path, ObjectStore};
    use rbe_proto::google::devtools::build::v1::publish_build_event_client::PublishBuildEventClient;
    use rbe_proto::google::devtools::build::v1::{
        build_event::BuildComponentStreamFinished, BuildEvent, StreamId,
    };

    const ID: &str = "7f0c9e8a-2b1d-4c3e-8f5a-1d2c3b4a5e6f";

    async fn replica(
        store: &Arc<dyn ObjectStore>,
        dir: &std::path::Path,
        name: &str,
    ) -> (BesStorage, Arc<Journal>) {
        let config = BesConfig {
            data_dir: dir.to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        };
        let storage = BesStorage::new(config.clone()).await.unwrap();
        let archive = Arc::new(Archive::new(store.clone(), "p/", config));
        let journal = Journal::new(store.clone(), "p/", name, storage.clone(), archive);
        (storage, Arc::new(journal))
    }

    fn message(sequence_number: i64, event: Option<Event>) -> PublishBuildToolEventStreamRequest {
        PublishBuildToolEventStreamRequest {
            ordered_build_event: Some(OrderedBuildEvent {
                stream_id: Some(StreamId {
                    invocation_id: ID.to_string(),
                    ..Default::default()
                }),
                sequence_number,
                event: event.map(|event| BuildEvent {
                    event: Some(event),
                    ..Default::default()
                }),
            }),
            ..Default::default()
        }
    }

    /// An open stream to a server of a service that journals every
    /// `flush_every`.
    struct Client {
        events: mpsc::UnboundedSender<PublishBuildToolEventStreamRequest>,
        acks: Streaming<PublishBuildToolEventStreamResponse>,
    }

    impl Client {
        async fn connect(service: BesService) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let incoming =
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(service.into_service())
                    .serve_with_incoming(incoming),
            );
            let mut client = PublishBuildEventClient::connect(format!("http://{address}"))
                .await
                .unwrap();
            let (events, rx) = mpsc::unbounded_channel();
            let acks = client
                .publish_build_tool_event_stream(UnboundedReceiverStream::new(rx))
                .await
                .unwrap()
                .into_inner();
            Self { events, acks }
        }

        async fn ack(&mut self) -> i64 {
            tokio::time::timeout(Duration::from_secs(30), self.acks.message())
                .await
                .expect("an acknowledgement in time")
                .unwrap()
                .expect("the stream is open")
                .sequence_number
        }
    }

    async fn segments(store: &Arc<dyn ObjectStore>) -> usize {
        store
            .list(Some(&Path::from("p/bes/segments")))
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len()
    }

    #[tokio::test]
    async fn a_journaled_stream_acknowledges_only_what_the_journal_holds() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (storage, journal) = replica(&store, a.path(), "a").await;
        let service = BesService::new(storage).with_journal(journal, Duration::from_secs(3600));
        let mut client = Client::connect(service).await;

        client.events.send(message(1, None)).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), client.acks.message())
                .await
                .is_err(),
            "nothing is acknowledged before its flush"
        );
        assert_eq!(segments(&store).await, 0);

        let finished = Event::ComponentStreamFinished(BuildComponentStreamFinished::default());
        client.events.send(message(2, Some(finished))).unwrap();
        assert_eq!((client.ack().await, client.ack().await), (1, 2));
        assert_eq!(segments(&store).await, 1);

        let (_, follower) = replica(&store, b.path(), "b").await;
        follower.resume(false).await;
        assert_eq!(follower.catch_up().await.unwrap(), 2);
    }

    #[tokio::test]
    async fn a_journaled_stream_is_flushed_every_interval() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let dir = tempfile::tempdir().unwrap();
        let (storage, journal) = replica(&store, dir.path(), "a").await;
        let service = BesService::new(storage).with_journal(journal, Duration::from_millis(20));
        let mut client = Client::connect(service).await;

        client.events.send(message(1, None)).unwrap();
        assert_eq!(client.ack().await, 1, "the stream is still open");
        assert_eq!(segments(&store).await, 1);
    }

    async fn connect_with_principal(service: BesService, principal: Principal) -> Client {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let incoming =
            tonic::transport::server::TcpIncoming::from_listener(listener, true, None).unwrap();
        let intercepted = tonic::service::interceptor::InterceptedService::new(
            service.into_service(),
            move |mut req: tonic::Request<()>| {
                req.extensions_mut().insert(principal.clone());
                Ok(req)
            },
        );
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(intercepted)
                .serve_with_incoming(incoming),
        );
        let mut client = PublishBuildEventClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        let (events, rx) = mpsc::unbounded_channel();
        let acks = client
            .publish_build_tool_event_stream(UnboundedReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        Client { events, acks }
    }

    fn bazel_event_message(
        sequence_number: i64,
        project_id: &str,
        payload: BazelPayload,
    ) -> PublishBuildToolEventStreamRequest {
        let bazel = BazelBuildEvent {
            payload: Some(payload),
            ..Default::default()
        };
        let mut req = message(
            sequence_number,
            Some(Event::BazelEvent(prost_types::Any {
                type_url: "type.googleapis.com/build_event_stream.BuildEvent".to_string(),
                value: bazel.encode_to_vec(),
            })),
        );
        req.project_id = project_id.to_string();
        req
    }

    fn build_metadata_message(
        sequence_number: i64,
        project_id: &str,
        entries: &[(&str, &str)],
    ) -> PublishBuildToolEventStreamRequest {
        let metadata = entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        bazel_event_message(
            sequence_number,
            project_id,
            BazelPayload::BuildMetadata(BazelBuildMetadata { metadata }),
        )
    }

    fn started_message(
        sequence_number: i64,
        project_id: &str,
    ) -> PublishBuildToolEventStreamRequest {
        bazel_event_message(
            sequence_number,
            project_id,
            BazelPayload::Started(rbe_proto::build::bazel::build_event_stream::BuildStarted {
                command: "test".to_string(),
                ..Default::default()
            }),
        )
    }

    fn finished_message(
        sequence_number: i64,
        project_id: &str,
    ) -> PublishBuildToolEventStreamRequest {
        let mut req = message(
            sequence_number,
            Some(Event::ComponentStreamFinished(
                BuildComponentStreamFinished::default(),
            )),
        );
        req.project_id = project_id.to_string();
        req
    }

    #[tokio::test]
    async fn native_ci_principal_stamps_build_metadata_in_events_jsonl_and_journal_replay() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (storage, journal) = replica(&store, a.path(), "a").await;
        let service =
            BesService::new(storage.clone()).with_journal(journal, Duration::from_secs(3600));
        let tenant = Tenant::parse("gh-acme-repo").unwrap();
        let principal = Principal {
            role: rbe_core::principal::Role::Client,
            name: "github-ci:gh-acme-repo:1000000000000777:buildifier".to_string(),
            membership: Membership::Of(vec![tenant]),
            sandboxes: false,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::GitHub {
                default_branch: true,
            },
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: Some(NativeCiIdentity {
                jti: "jti-stamp-1".to_string(),
                run_id: NATIVE_CI_RUN_ID_MIN + 777,
                attempt: 2,
                job_slug: "buildifier".to_string(),
                job_name: "buildifier".to_string(),
            }),
        };
        let mut client = connect_with_principal(service, principal).await;
        let sha = "a".repeat(40);
        client
            .events
            .send(started_message(1, "gh-acme-repo"))
            .unwrap();
        client
            .events
            .send(build_metadata_message(
                2,
                "gh-acme-repo",
                &[
                    ("GITHUB_RUN_ID", "99"),
                    ("GITHUB_RUN_ATTEMPT", "1"),
                    ("JOB_NAME", "spoofed"),
                    ("JOB_NAME_EXPLICIT", "false"),
                    (NATIVE_CI_SOURCE_KEY, "spoofed-source"),
                    ("COMMIT_SHA", &sha),
                    ("REPO_URL", "https://github.com/acme/repo"),
                ],
            ))
            .unwrap();
        client
            .events
            .send(finished_message(3, "gh-acme-repo"))
            .unwrap();
        assert_eq!(
            (client.ack().await, client.ack().await, client.ack().await),
            (1, 2, 3)
        );

        let live = storage.get_build(ID).await.unwrap().unwrap();
        assert_eq!(
            live.metadata.get("GITHUB_RUN_ID").map(String::as_str),
            Some("1000000000000777")
        );
        assert_eq!(
            live.metadata.get("GITHUB_RUN_ATTEMPT").map(String::as_str),
            Some("2")
        );
        assert_eq!(
            live.metadata.get("JOB_NAME").map(String::as_str),
            Some("buildifier")
        );
        assert_eq!(
            live.metadata.get("JOB_NAME_EXPLICIT").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            live.metadata.get(NATIVE_CI_SOURCE_KEY).map(String::as_str),
            Some(NATIVE_CI_SOURCE_VALUE)
        );
        assert_eq!(
            live.metadata.get("COMMIT_SHA").map(String::as_str),
            Some(sha.as_str())
        );

        let events_jsonl = std::fs::read_to_string(storage.config().events_path(ID)).unwrap();
        assert!(!events_jsonl.contains("spoofed"));
        assert!(events_jsonl.contains("1000000000000777"));

        let _ = std::fs::remove_file(storage.config().summary_path(ID));
        let restarted = BesStorage::new(BesConfig {
            data_dir: a.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let rebuilt = restarted.get_build(ID).await.unwrap().unwrap();
        assert_eq!(
            rebuilt.metadata.get("GITHUB_RUN_ID").map(String::as_str),
            Some("1000000000000777")
        );
        assert_eq!(
            rebuilt.metadata.get("JOB_NAME").map(String::as_str),
            Some("buildifier")
        );
        assert_eq!(
            rebuilt
                .metadata
                .get(NATIVE_CI_SOURCE_KEY)
                .map(String::as_str),
            Some(NATIVE_CI_SOURCE_VALUE)
        );

        let (follower_storage, follower) = replica(&store, b.path(), "b").await;
        follower.resume(false).await;
        assert_eq!(follower.catch_up().await.unwrap(), 3);
        let replayed = follower_storage.get_build(ID).await.unwrap().unwrap();
        assert_eq!(
            replayed.metadata.get("GITHUB_RUN_ID").map(String::as_str),
            Some("1000000000000777")
        );
        assert_eq!(
            replayed
                .metadata
                .get(NATIVE_CI_SOURCE_KEY)
                .map(String::as_str),
            Some(NATIVE_CI_SOURCE_VALUE)
        );
        assert_eq!(
            replayed.metadata.get("COMMIT_SHA").map(String::as_str),
            Some(sha.as_str())
        );
    }

    #[tokio::test]
    async fn native_ci_nobazelrc_stream_synthesizes_metadata_in_events_jsonl_and_journal_replay() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (storage, journal) = replica(&store, a.path(), "a").await;
        let service =
            BesService::new(storage.clone()).with_journal(journal, Duration::from_secs(3600));
        let tenant = Tenant::parse("gh-acme-repo").unwrap();
        let principal = Principal {
            role: rbe_core::principal::Role::Developer,
            name: "github-ci:gh-acme-repo:1000000000000888:test-linux".to_string(),
            membership: Membership::Of(vec![tenant]),
            sandboxes: false,
            readonly: true,
            issuer: rbe_core::principal::IssuerKind::GitHub {
                default_branch: false,
            },
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: Some(NativeCiIdentity {
                jti: "jti-nobazelrc-1".to_string(),
                run_id: NATIVE_CI_RUN_ID_MIN + 888,
                attempt: 3,
                job_slug: "test-linux".to_string(),
                job_name: "test (linux)".to_string(),
            }),
        };
        let mut client = connect_with_principal(service, principal).await;
        client
            .events
            .send(started_message(1, "gh-acme-repo"))
            .unwrap();
        client
            .events
            .send(finished_message(2, "gh-acme-repo"))
            .unwrap();
        assert_eq!((client.ack().await, client.ack().await), (1, 2));

        let live = storage.get_build(ID).await.unwrap().unwrap();
        assert_eq!(live.tenant, "gh-acme-repo");
        assert_eq!(
            live.metadata.get("GITHUB_RUN_ID").map(String::as_str),
            Some("1000000000000888")
        );
        assert_eq!(
            live.metadata.get("GITHUB_RUN_ATTEMPT").map(String::as_str),
            Some("3")
        );
        assert_eq!(
            live.metadata.get("JOB_NAME").map(String::as_str),
            Some("test (linux)")
        );
        assert_eq!(
            live.metadata.get("JOB_NAME_EXPLICIT").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            live.metadata.get(NATIVE_CI_SOURCE_KEY).map(String::as_str),
            Some(NATIVE_CI_SOURCE_VALUE)
        );

        let _ = std::fs::remove_file(storage.config().summary_path(ID));
        let restarted = BesStorage::new(BesConfig {
            data_dir: a.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let rebuilt = restarted.get_build(ID).await.unwrap().unwrap();
        assert_eq!(
            rebuilt.metadata.get("GITHUB_RUN_ID").map(String::as_str),
            Some("1000000000000888")
        );
        assert_eq!(
            rebuilt.metadata.get("JOB_NAME").map(String::as_str),
            Some("test (linux)")
        );
        assert_eq!(
            rebuilt
                .metadata
                .get(NATIVE_CI_SOURCE_KEY)
                .map(String::as_str),
            Some(NATIVE_CI_SOURCE_VALUE)
        );

        let (follower_storage, follower) = replica(&store, b.path(), "b").await;
        follower.resume(false).await;
        assert_eq!(follower.catch_up().await.unwrap(), 2);
        let replayed = follower_storage.get_build(ID).await.unwrap().unwrap();
        assert_eq!(
            replayed.metadata.get("GITHUB_RUN_ID").map(String::as_str),
            Some("1000000000000888")
        );
        assert_eq!(
            replayed
                .metadata
                .get(NATIVE_CI_SOURCE_KEY)
                .map(String::as_str),
            Some(NATIVE_CI_SOURCE_VALUE)
        );
    }

    #[tokio::test]
    async fn non_native_principal_strips_spoofed_native_ci_metadata_before_events_jsonl_and_journal(
    ) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (storage, journal) = replica(&store, a.path(), "a").await;
        let service =
            BesService::new(storage.clone()).with_journal(journal, Duration::from_secs(3600));
        let tenant = Tenant::parse("gh-acme-repo").unwrap();
        let principal = Principal {
            role: rbe_core::principal::Role::Developer,
            name: "github:123:456".to_string(),
            membership: Membership::Of(vec![tenant]),
            sandboxes: false,
            readonly: true,
            issuer: rbe_core::principal::IssuerKind::GitHub {
                default_branch: false,
            },
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };
        let mut client = connect_with_principal(service, principal).await;
        let sha = "b".repeat(40);
        client
            .events
            .send(build_metadata_message(
                1,
                "gh-acme-repo",
                &[
                    (NATIVE_CI_SOURCE_KEY, NATIVE_CI_SOURCE_VALUE),
                    ("GITHUB_RUN_ID", "1000000000000999"),
                    ("JOB_NAME", "spoof"),
                    ("COMMIT_SHA", &sha),
                ],
            ))
            .unwrap();
        client
            .events
            .send(finished_message(2, "gh-acme-repo"))
            .unwrap();
        assert_eq!((client.ack().await, client.ack().await), (1, 2));

        let live = storage.get_build(ID).await.unwrap().unwrap();
        assert!(!live.metadata.contains_key(NATIVE_CI_SOURCE_KEY));
        assert!(!live.metadata.contains_key("GITHUB_RUN_ID"));
        assert_eq!(
            live.metadata.get("COMMIT_SHA").map(String::as_str),
            Some(sha.as_str())
        );

        let events_jsonl = std::fs::read_to_string(storage.config().events_path(ID)).unwrap();
        assert!(!events_jsonl.contains(NATIVE_CI_SOURCE_KEY));
        assert!(!events_jsonl.contains("1000000000000999"));

        let _ = std::fs::remove_file(storage.config().summary_path(ID));
        let restarted = BesStorage::new(BesConfig {
            data_dir: a.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let rebuilt = restarted.get_build(ID).await.unwrap().unwrap();
        assert!(!rebuilt.metadata.contains_key(NATIVE_CI_SOURCE_KEY));
        assert!(!rebuilt.metadata.contains_key("GITHUB_RUN_ID"));

        let (follower_storage, follower) = replica(&store, b.path(), "b").await;
        follower.resume(false).await;
        assert_eq!(follower.catch_up().await.unwrap(), 2);
        let replayed = follower_storage.get_build(ID).await.unwrap().unwrap();
        assert!(!replayed.metadata.contains_key(NATIVE_CI_SOURCE_KEY));
        assert!(!replayed.metadata.contains_key("GITHUB_RUN_ID"));
    }

    #[tokio::test]
    async fn unjournaled_stream_synthesizes_native_ci_and_preserves_github_actions_run_ids() {
        let dir = tempfile::tempdir().unwrap();
        let storage = BesStorage::new(BesConfig {
            data_dir: dir.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let service = BesService::new(storage.clone());
        let tenant = Tenant::parse("gh-acme-repo").unwrap();

        let actions_principal = Principal {
            role: rbe_core::principal::Role::Developer,
            name: "github:123:456".to_string(),
            membership: Membership::Of(vec![tenant.clone()]),
            sandboxes: false,
            readonly: true,
            issuer: rbe_core::principal::IssuerKind::GitHub {
                default_branch: false,
            },
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: None,
        };
        let mut actions_client = connect_with_principal(service.clone(), actions_principal).await;
        actions_client
            .events
            .send(build_metadata_message(
                1,
                "gh-acme-repo",
                &[
                    (NATIVE_CI_SOURCE_KEY, NATIVE_CI_SOURCE_VALUE),
                    ("GITHUB_RUN_ID", "12345"),
                    ("GITHUB_RUN_ATTEMPT", "2"),
                    ("JOB_NAME", "test-darwin"),
                ],
            ))
            .unwrap();
        actions_client
            .events
            .send(finished_message(2, "gh-acme-repo"))
            .unwrap();
        assert_eq!(
            (actions_client.ack().await, actions_client.ack().await),
            (1, 2)
        );
        let actions_build = storage.get_build(ID).await.unwrap().unwrap();
        assert!(!actions_build.metadata.contains_key(NATIVE_CI_SOURCE_KEY));
        assert_eq!(
            actions_build
                .metadata
                .get("GITHUB_RUN_ID")
                .map(String::as_str),
            Some("12345")
        );

        let dir2 = tempfile::tempdir().unwrap();
        let storage2 = BesStorage::new(BesConfig {
            data_dir: dir2.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let native_principal = Principal {
            role: rbe_core::principal::Role::Client,
            name: "github-ci:gh-acme-repo:1000000000000555:lint".to_string(),
            membership: Membership::Of(vec![tenant]),
            sandboxes: false,
            readonly: false,
            issuer: rbe_core::principal::IssuerKind::GitHub {
                default_branch: true,
            },
            worker_pool: rbe_core::principal::WorkerPool::default_pool(),
            native_ci: Some(NativeCiIdentity {
                jti: "jti-unjournaled-1".to_string(),
                run_id: NATIVE_CI_RUN_ID_MIN + 555,
                attempt: 1,
                job_slug: "lint".to_string(),
                job_name: "lint".to_string(),
            }),
        };
        let mut native_client =
            connect_with_principal(BesService::new(storage2.clone()), native_principal).await;
        native_client
            .events
            .send(started_message(1, "gh-acme-repo"))
            .unwrap();
        native_client
            .events
            .send(finished_message(2, "gh-acme-repo"))
            .unwrap();
        assert_eq!(
            (native_client.ack().await, native_client.ack().await),
            (1, 2)
        );
        let _ = std::fs::remove_file(storage2.config().summary_path(ID));
        let restarted = BesStorage::new(BesConfig {
            data_dir: dir2.path().to_path_buf(),
            max_retention_days: None,
            ..Default::default()
        })
        .await
        .unwrap();
        let rebuilt = restarted.get_build(ID).await.unwrap().unwrap();
        assert_eq!(
            rebuilt.metadata.get("GITHUB_RUN_ID").map(String::as_str),
            Some("1000000000000555")
        );
        assert_eq!(
            rebuilt
                .metadata
                .get(NATIVE_CI_SOURCE_KEY)
                .map(String::as_str),
            Some(NATIVE_CI_SOURCE_VALUE)
        );
    }
}
