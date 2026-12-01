//! Post-quantum hybrid suite `pq1` and the three swarm rights.
//!
//! SeekStorm stores HMAC and signature bytes opaquely. The algorithms live in
//! this crate. A peer is accepted only when the post-quantum half and the
//! classical half both verify.

#![forbid(unsafe_code)]

pub mod capabilities;
pub mod pq1;
