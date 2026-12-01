//! Joint object-store and key-value backend for a SeekStorm swarm.
//!
//! Committed levels (`index.bin`, docstore, facet, vectors) are immutable
//! objects named `{swarm}/{index}/{shard}/{level}/{hash}`. The key-value store
//! holds the shard pointer, the fencing token, and the oplog tail `log/{seq}`.
//!
//! Publish order is fixed: write the object, read back the expected length,
//! then compare-and-swap the pointer. A [`Record::Commit`] carries that same
//! hash. Replay applies named objects for `seq <= pointer.seq` and the tail
//! only for `seq` greater than that. Search reads the local memory map when
//! its hash matches the pointer held by the process: that path does not GET
//! an object and does not read the key-value store. Hydration downloads only
//! a level whose hash changed.
//!
//! The S3 and key-value implementations in this crate are in-memory fakes.
//! Tests talk to those fakes; there is no network and no cloud account.

mod backend;
mod model;
mod process;

pub use backend::Backend;
pub use model::{
    Announcement, Cert, Error, LevelObject, ObjectRef, Placement, Record, Right, Role, Settings,
    ShardPointer, ShardSummary, StoreOp, StoredDoc, content_hash, doc_id, object_key, replay,
};
pub use process::{HydrationStep, Process, Published};
