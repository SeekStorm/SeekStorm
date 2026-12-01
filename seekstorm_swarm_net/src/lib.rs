//! Discovery and the `pq1` session for a SeekStorm swarm.
//!
//! Nodes meet from a shared secret and the encrypted settings. Announcements are
//! AES-256-GCM under the transport key and signed with ML-DSA-65 and Ed25519.
//! The session completes ML-KEM-768 and X25519 before any oplog pull or shard search.
//!
//! Sockets opened here bind to loopback. The DHT in this crate is an in-process topic
//! store keyed by `swarm_id`. It does not contact a public DHT.

#![allow(missing_docs)]

mod crypto;
mod discovery;
mod error;
mod session;

pub use discovery::{
    Announcement, Envelope, MembershipCache, MembershipStore, MemoryDht, NodeIdentity, NodeMailbox,
    ShardClaim, ShardRole, SwarmSecret, SwarmSettings, SwarmView, open, payload_hides_index, seal,
};
pub use error::NetError;
pub use session::{
    ClientRequest, FanoutArgs, OplogFrame, PooledSession, Pq1Session, ServerReply, SessionPool,
    SessionTable, connect_loopback, connect_loopback_without_mlkem, listen_loopback, open_client,
    push_envelope, recv_envelope, serve,
};
