use std::collections::{HashSet, VecDeque};

use crate::core::is_safe_nack_reason;

use super::error_codes::{BAD_STATE, BAD_VERSION, DUPLICATE_ACK, UNKNOWN_ACK};
use super::pb::envelope::Body;
use super::{Envelope, PROTOCOL_VERSION, error_envelope, hello_ack};

/// Unacked batches allowed on a stream before the client sends `FlowControl`.
pub const DEFAULT_MAX_IN_FLIGHT: u32 = 1;
const MAX_IN_FLIGHT_CAP: u32 = 1024;
/// Recent NACK batch ids remembered so a duplicate NACK is a no-op.
const RECENT_NACKS: usize = 64;

/// Where a session is in the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Waiting for `Hello`.
    ExpectHello,
    /// Waiting for `JoinGroup`.
    ExpectJoin,
    /// Joined: batches flow and acks are accepted.
    Active,
    /// Closed after an error or `Leave`.
    Closed,
}

/// Work a frame asks the server to do outside the session.
#[derive(Debug)]
pub enum Effect {
    /// Join the group.
    Join {
        /// The group to join.
        group_id: String,
        /// The consumer id to join as.
        consumer_id: String,
    },
    /// Ack a batch.
    Ack {
        /// The batch to ack.
        batch_id: u64,
        /// Optional attempt id (0 = legacy).
        attempt_id: u64,
    },
    /// Nack a batch.
    Nack {
        /// The batch to nack.
        batch_id: u64,
        /// Optional attempt id (0 = legacy).
        attempt_id: u64,
        /// Poison toward quarantine.
        poison: bool,
        /// Optional short reason.
        reason: String,
        /// Client delay hint. `None` uses the group's backoff.
        retry_after_ms: Option<u64>,
    },
    /// Extend the soft lease on an outstanding batch.
    Renew {
        /// The batch to keep.
        batch_id: u64,
        /// Attempt id. Zero means unspecified.
        attempt_id: u64,
    },
    /// Leave the group.
    Leave,
}

/// What the server does after one client frame.
#[derive(Debug)]
pub struct Step {
    /// Frames to send back, in order.
    pub frames: Vec<Envelope>,
    /// Work to do, in order.
    pub effects: Vec<Effect>,
    /// True when the stream ends after the frames are sent.
    pub close: bool,
}

/// The protocol state machine for one stream, without I/O. Feed it client
/// frames with [`Session::on_frame`]; send its frames and carry out its
/// effects.
#[derive(Debug)]
pub struct Session {
    phase: Phase,
    max_in_flight: u32,
    outstanding: HashSet<u64>,
    acked: HashSet<u64>,
    nacked: VecDeque<u64>,
}

impl Default for Session {
    fn default() -> Self {
        Self::new()
    }
}

impl Session {
    /// A session waiting for `Hello`.
    pub fn new() -> Self {
        Self {
            phase: Phase::ExpectHello,
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            outstanding: HashSet::new(),
            acked: HashSet::new(),
            nacked: VecDeque::new(),
        }
    }

    /// Where the session is.
    pub fn phase(&self) -> Phase {
        self.phase
    }

    /// Unacked batches allowed on this stream.
    pub fn max_in_flight(&self) -> u32 {
        self.max_in_flight
    }

    /// Batches sent and not yet acked.
    pub fn outstanding_len(&self) -> usize {
        self.outstanding.len()
    }

    /// True when the session is active and below its in-flight limit.
    pub fn can_assign(&self) -> bool {
        self.phase == Phase::Active && (self.outstanding.len() as u32) < self.max_in_flight
    }

    /// Record a batch sent to the client.
    pub fn note_assigned(&mut self, batch_id: u64) {
        self.outstanding.insert(batch_id);
    }

    /// Close the session.
    pub fn close(&mut self) {
        self.phase = Phase::Closed;
    }

    /// Handle one client frame. A frame that breaks the protocol closes the session with an error frame.
    pub fn on_frame(&mut self, env: &Envelope) -> Step {
        if self.phase == Phase::Closed {
            return close_step(BAD_STATE, "session closed");
        }
        if env.version != PROTOCOL_VERSION {
            self.phase = Phase::Closed;
            return close_step(BAD_VERSION, "unsupported envelope version");
        }
        let Some(body) = &env.body else {
            self.phase = Phase::Closed;
            return close_step(BAD_STATE, "missing envelope body");
        };
        match (self.phase, body) {
            (Phase::ExpectHello, Body::Hello(hello)) => {
                if hello.protocol_version != PROTOCOL_VERSION {
                    self.phase = Phase::Closed;
                    return close_step(BAD_VERSION, "unsupported protocol version");
                }
                self.phase = Phase::ExpectJoin;
                Step {
                    frames: vec![hello_ack(PROTOCOL_VERSION)],
                    effects: Vec::new(),
                    close: false,
                }
            }
            (Phase::ExpectJoin, Body::JoinGroup(join)) => {
                if join.group_id.is_empty() || join.consumer_id.is_empty() {
                    self.phase = Phase::Closed;
                    return close_step(BAD_STATE, "group_id and consumer_id are required");
                }
                self.phase = Phase::Active;
                Step {
                    frames: Vec::new(),
                    effects: vec![Effect::Join {
                        group_id: join.group_id.clone(),
                        consumer_id: join.consumer_id.clone(),
                    }],
                    close: false,
                }
            }
            (Phase::Active, Body::Ack(ack)) => self.on_ack(ack.batch_id, ack.attempt_id),
            (Phase::Active, Body::Nack(nack)) => {
                let class = super::pb::NackClass::try_from(nack.class)
                    .unwrap_or(super::pb::NackClass::Unspecified);
                let poison = nack.poison || class == super::pb::NackClass::Poison;
                let retry_after_ms = if !poison && class == super::pb::NackClass::RetryAfter {
                    Some(nack.retry_after_ms)
                } else {
                    None
                };
                self.on_nack(
                    nack.batch_id,
                    nack.attempt_id,
                    poison,
                    nack.reason.clone(),
                    retry_after_ms,
                )
            }
            (Phase::Active, Body::Renew(renew)) => self.on_renew(renew.batch_id, renew.attempt_id),
            (Phase::Active, Body::FlowControl(flow)) => {
                if flow.max_in_flight == 0 || flow.max_in_flight > MAX_IN_FLIGHT_CAP {
                    self.phase = Phase::Closed;
                    return close_step(BAD_STATE, "max_in_flight out of range");
                }
                self.max_in_flight = flow.max_in_flight;
                Step {
                    frames: Vec::new(),
                    effects: Vec::new(),
                    close: false,
                }
            }
            (Phase::Active, Body::Heartbeat(_)) => Step {
                frames: Vec::new(),
                effects: Vec::new(),
                close: false,
            },
            (Phase::Active, Body::Leave(_)) => {
                self.phase = Phase::Closed;
                Step {
                    frames: Vec::new(),
                    effects: vec![Effect::Leave],
                    close: true,
                }
            }
            _ => {
                self.phase = Phase::Closed;
                close_step(BAD_STATE, "unexpected frame for session state")
            }
        }
    }

    fn on_ack(&mut self, batch_id: u64, attempt_id: u64) -> Step {
        if self.acked.contains(&batch_id) {
            self.phase = Phase::Closed;
            return close_step(DUPLICATE_ACK, "duplicate ack");
        }
        if !self.outstanding.remove(&batch_id) {
            self.phase = Phase::Closed;
            return close_step(UNKNOWN_ACK, "unknown ack");
        }
        self.acked.insert(batch_id);
        Step {
            frames: Vec::new(),
            effects: vec![Effect::Ack {
                batch_id,
                attempt_id,
            }],
            close: false,
        }
    }

    fn on_nack(
        &mut self,
        batch_id: u64,
        attempt_id: u64,
        poison: bool,
        reason: String,
        retry_after_ms: Option<u64>,
    ) -> Step {
        if self.nacked.contains(&batch_id) {
            return Step {
                frames: Vec::new(),
                effects: Vec::new(),
                close: false,
            };
        }
        if !self.outstanding.remove(&batch_id) {
            self.phase = Phase::Closed;
            return close_step(UNKNOWN_ACK, "unknown nack");
        }
        if !is_safe_nack_reason(&reason) {
            self.phase = Phase::Closed;
            return close_step(
                BAD_STATE,
                "nack reason must be at most 64 bytes of [a-z0-9_.-]",
            );
        }
        self.nacked.push_back(batch_id);
        if self.nacked.len() > RECENT_NACKS {
            self.nacked.pop_front();
        }
        Step {
            frames: Vec::new(),
            effects: vec![Effect::Nack {
                batch_id,
                attempt_id,
                poison,
                reason,
                retry_after_ms,
            }],
            close: false,
        }
    }

    fn on_renew(&mut self, batch_id: u64, attempt_id: u64) -> Step {
        if !self.outstanding.contains(&batch_id) {
            return Step {
                frames: Vec::new(),
                effects: Vec::new(),
                close: false,
            };
        }
        Step {
            frames: Vec::new(),
            effects: vec![Effect::Renew {
                batch_id,
                attempt_id,
            }],
            close: false,
        }
    }
}

fn close_step(code: u32, message: &str) -> Step {
    Step {
        frames: vec![error_envelope(code, message)],
        effects: Vec::new(),
        close: true,
    }
}
