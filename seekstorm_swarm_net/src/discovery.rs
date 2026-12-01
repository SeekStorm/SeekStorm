//! Announcements, the local view, gossip, and the in-process DHT topic.
//!
//! A node derives `swarm_id` from the operator seed and the canonical settings.
//! The same seed and settings produce the same id. The announcement plaintext is
//! encrypted with the transport key, so a different secret cannot read shard roles.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::crypto::{self, EdIdentity, MlDsaIdentity};
use crate::error::NetError;

/// Operator secret. 32 bytes from a CSPRNG, not a password.
#[derive(Clone)]
pub struct SwarmSecret([u8; 32]);

impl SwarmSecret {
    /// Build a secret from an existing 32-byte seed.
    pub fn from_seed(seed: [u8; 32]) -> Self {
        Self(seed)
    }

    /// SHAKE256 of `pq1`, the seed, and the canonical settings.
    pub fn swarm_id(&self, settings: &SwarmSettings) -> Result<[u8; 32], NetError> {
        let canonical = settings.canonical()?;
        Ok(crypto::shake256(&[b"pq1", &self.0, &canonical]))
    }

    pub(crate) fn transport_key(&self) -> [u8; 32] {
        crypto::transport_key(&self.0)
    }
}

/// Settings carried in the encrypted envelope. Membership is not part of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwarmSettings {
    /// Suite name. Only `pq1` is accepted.
    pub suite: String,
    /// Number of shards.
    pub shard_count: u32,
    /// Index names.
    pub indexes: Vec<String>,
    /// Port named by the settings.
    pub port: u16,
}

impl SwarmSettings {
    /// Canonical text hashed into `swarm_id`. Index names are sorted.
    pub fn canonical(&self) -> Result<Vec<u8>, NetError> {
        if self.suite != "pq1" {
            return Err(NetError::Suite);
        }
        let mut indexes = self.indexes.clone();
        indexes.sort();
        let text = format!(
            "suite=pq1\nshard_count={}\nindexes={}\nport={}\n",
            self.shard_count,
            indexes.join(","),
            self.port
        );
        Ok(text.into_bytes())
    }
}

/// Role announced for one shard.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardRole {
    /// Accepts writes for the shard.
    Active,
    /// Replays the shard.
    Backup,
}

/// One shard inside an announcement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardClaim {
    /// Index name.
    pub index: String,
    /// Shard ordinal.
    pub shard_id: u32,
    /// Active or backup.
    pub role: ShardRole,
    /// High seq the node has.
    pub seq: u64,
    /// Generation seq the node has published or applied.
    pub generation: u64,
    /// Fencing token. The higher token keeps the active role.
    pub fencing: u64,
}

/// Plaintext a node announces after it can decrypt the settings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Announcement {
    /// Node identity derived from its signing keys.
    pub node_id: [u8; 32],
    /// Addresses where the node accepts a pq1 session.
    pub addresses: Vec<String>,
    /// Unix seconds. The view drops the announcement at this instant.
    pub expires_unix: u64,
    /// Per-shard role, seq, generation, and fencing token.
    pub shards: Vec<ShardClaim>,
}

/// Ciphertext announcement plus both signatures. The plaintext is not in these bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Envelope {
    /// AES-GCM nonce.
    pub nonce: [u8; 12],
    /// AES-256-GCM ciphertext under the transport key.
    pub ciphertext: Vec<u8>,
    /// Ed25519 verifying key.
    pub ed25519_vk: [u8; 32],
    /// Ed25519 signature over the nonce and ciphertext.
    pub ed25519_sig: [u8; 64],
    /// ML-DSA-65 verifying key.
    pub mldsa_vk: Vec<u8>,
    /// ML-DSA-65 signature over the nonce and ciphertext.
    pub mldsa_sig: Vec<u8>,
}

/// Node signing keys. Both algorithms sign every announcement and handshake.
pub struct NodeIdentity {
    pub(crate) ml: MlDsaIdentity,
    pub(crate) ed: EdIdentity,
}

impl NodeIdentity {
    /// Generate a fresh ML-DSA-65 and Ed25519 pair.
    pub fn generate() -> Self {
        Self {
            ml: MlDsaIdentity::generate(),
            ed: EdIdentity::generate(),
        }
    }

    /// Stable id from the two public keys.
    pub fn node_id(&self) -> [u8; 32] {
        crypto::shake256(&[&self.ed.public_bytes(), &self.ml.public_bytes()])
    }

    pub(crate) fn sign(&self, message: &[u8]) -> ([u8; 64], Vec<u8>) {
        (self.ed.sign(message), self.ml.sign(message))
    }
}

fn signed_bytes(nonce: &[u8; 12], ciphertext: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(12 + ciphertext.len());
    message.extend_from_slice(nonce);
    message.extend_from_slice(ciphertext);
    message
}

/// Encrypt and sign an announcement. The node id is taken from `identity`.
pub fn seal(
    announcement: &Announcement,
    secret: &SwarmSecret,
    settings: &SwarmSettings,
    identity: &NodeIdentity,
) -> Result<Envelope, NetError> {
    let mut announcement = announcement.clone();
    announcement.node_id = identity.node_id();
    let swarm_id = secret.swarm_id(settings)?;
    let plaintext =
        serde_json::to_vec(&announcement).map_err(|_| NetError::Protocol("announcement"))?;
    let mut nonce = [0u8; 12];
    nonce.copy_from_slice(&crypto::shake256(&[b"nonce", &plaintext, &identity.node_id()])[..12]);
    // A deterministic nonce would repeat if the same announcement is sealed twice.
    // Mix in fresh OS bytes so two seals of one announcement do not reuse a nonce.
    let mut fresh = [0u8; 12];
    rand_fill(&mut fresh);
    for (slot, byte) in nonce.iter_mut().zip(fresh) {
        *slot ^= byte;
    }
    let ciphertext = crypto::aes_seal(&secret.transport_key(), &nonce, &plaintext, &swarm_id)?;
    let message = signed_bytes(&nonce, &ciphertext);
    let (ed25519_sig, mldsa_sig) = identity.sign(&message);
    Ok(Envelope {
        nonce,
        ciphertext,
        ed25519_vk: identity.ed.public_bytes(),
        ed25519_sig,
        mldsa_vk: identity.ml.public_bytes(),
        mldsa_sig,
    })
}

fn rand_fill(buf: &mut [u8]) {
    use rand::TryRng;
    rand::rngs::SysRng.try_fill_bytes(buf).expect("OS CSPRNG");
}

/// Verify both signatures and decrypt. A different secret fails here.
pub fn open(
    envelope: &Envelope,
    secret: &SwarmSecret,
    settings: &SwarmSettings,
) -> Result<Announcement, NetError> {
    if !signatures_valid(envelope) {
        return Err(NetError::Crypto);
    }
    let swarm_id = secret.swarm_id(settings)?;
    let plaintext = crypto::aes_open(
        &secret.transport_key(),
        &envelope.nonce,
        &envelope.ciphertext,
        &swarm_id,
    )?;
    let announcement: Announcement =
        serde_json::from_slice(&plaintext).map_err(|_| NetError::Protocol("announcement"))?;
    let bound = crypto::shake256(&[envelope.ed25519_vk.as_slice(), envelope.mldsa_vk.as_slice()]);
    if announcement.node_id != bound {
        return Err(NetError::Crypto);
    }
    Ok(announcement)
}

/// Both ML-DSA-65 and Ed25519 must verify. An unsigned or wrongly signed envelope is not kept.
pub(crate) fn signatures_valid(envelope: &Envelope) -> bool {
    if envelope.mldsa_vk.is_empty() || envelope.mldsa_sig.is_empty() {
        return false;
    }
    let message = signed_bytes(&envelope.nonce, &envelope.ciphertext);
    crypto::ed25519_verify(&envelope.ed25519_vk, &message, &envelope.ed25519_sig)
        && crypto::mldsa_verify(&envelope.mldsa_vk, &message, &envelope.mldsa_sig)
}

impl Envelope {
    /// Id used to tell gossip which envelopes a node already holds.
    pub fn id(&self) -> [u8; 32] {
        crypto::shake256(&[&self.ciphertext])
    }

    /// Bytes stored under the DHT topic. They do not contain the announcement plaintext.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(b"SSN1");
        out.extend_from_slice(&self.nonce);
        write_u32(&mut out, self.ciphertext.len() as u32);
        out.extend_from_slice(&self.ciphertext);
        out.extend_from_slice(&self.ed25519_vk);
        out.extend_from_slice(&self.ed25519_sig);
        write_u32(&mut out, self.mldsa_vk.len() as u32);
        out.extend_from_slice(&self.mldsa_vk);
        write_u32(&mut out, self.mldsa_sig.len() as u32);
        out.extend_from_slice(&self.mldsa_sig);
        out
    }

    /// Inverse of [`Envelope::to_bytes`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, NetError> {
        let mut input = bytes;
        let magic = take(&mut input, 4)?;
        if magic != b"SSN1" {
            return Err(NetError::Protocol("envelope magic"));
        }
        let mut nonce = [0u8; 12];
        nonce.copy_from_slice(take(&mut input, 12)?);
        let ciphertext_len = read_u32(&mut input)? as usize;
        let ciphertext = take_vec(&mut input, ciphertext_len)?;
        let mut ed25519_vk = [0u8; 32];
        ed25519_vk.copy_from_slice(take(&mut input, 32)?);
        let mut ed25519_sig = [0u8; 64];
        ed25519_sig.copy_from_slice(take(&mut input, 64)?);
        let mldsa_vk_len = read_u32(&mut input)? as usize;
        let mldsa_vk = take_vec(&mut input, mldsa_vk_len)?;
        let mldsa_sig_len = read_u32(&mut input)? as usize;
        let mldsa_sig = take_vec(&mut input, mldsa_sig_len)?;
        Ok(Self {
            nonce,
            ciphertext,
            ed25519_vk,
            ed25519_sig,
            mldsa_vk,
            mldsa_sig,
        })
    }
}

pub(crate) fn write_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

pub(crate) fn read_u32(input: &mut &[u8]) -> Result<u32, NetError> {
    let bytes = take(input, 4)?;
    Ok(u32::from_be_bytes(bytes.try_into().unwrap()))
}

pub(crate) fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], NetError> {
    if input.len() < len {
        return Err(NetError::Protocol("short buffer"));
    }
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}

pub(crate) fn take_vec(input: &mut &[u8], len: usize) -> Result<Vec<u8>, NetError> {
    if len > 1_048_576 {
        return Err(NetError::Protocol("frame too large"));
    }
    Ok(take(input, len)?.to_vec())
}

/// View reconstructed by one node. Expired announcements leave it.
#[derive(Clone, Debug, Default)]
pub struct SwarmView {
    nodes: Vec<Announcement>,
    /// Position of each node id. A new announcement does not scan `nodes`.
    by_node: HashMap<[u8; 32], usize>,
    /// Winning active per `(index, shard)`, filled by [`SwarmView::resolve`].
    actives: Vec<(String, u32, [u8; 32])>,
}

impl SwarmView {
    /// Insert or replace an announcement.
    ///
    /// Duplicate actives are resolved only when this claim can change who wins.
    /// A backup that does not replace an active claim is stored and the winner
    /// map is left as it is. An announcement whose expiry is already due is not kept.
    /// Dropping a backup does not rebuild the winner map.
    pub fn observe(&mut self, announcement: Announcement, now: u64) {
        if announcement.expires_unix <= now {
            let active_left = self.holds_active(&announcement.node_id);
            if self.drop_node(&announcement.node_id) && active_left {
                self.resolve();
            }
            return;
        }
        // A faster read of an older announcement must not replace a higher fencing token.
        // The view is already resolved, so a rejected replay does not scan it again.
        if let Some(&pos) = self.by_node.get(&announcement.node_id) {
            if stale_active_replay(&self.nodes[pos], &announcement) {
                return;
            }
            let rebuild = claim_changes_winner(&self.nodes[pos], &announcement);
            self.nodes[pos] = announcement;
            if rebuild {
                self.resolve();
            }
            return;
        }
        let rebuild = announcement
            .shards
            .iter()
            .any(|shard| shard.role == ShardRole::Active);
        let node_id = announcement.node_id;
        self.by_node.insert(node_id, self.nodes.len());
        self.nodes.push(announcement);
        if rebuild {
            self.resolve();
        }
    }

    /// Drop announcements whose expiry is at or before `now`.
    pub fn expire(&mut self, now: u64) {
        if self.drop_expired(now) {
            self.resolve();
        }
    }

    /// Announcements still in the view.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// True when the view is empty.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    fn cached(&self, node_id: &[u8; 32]) -> Option<Announcement> {
        self.nodes
            .iter()
            .find(|node| &node.node_id == node_id)
            .cloned()
    }

    fn contains(&self, node_id: &[u8; 32]) -> bool {
        self.nodes.iter().any(|node| &node.node_id == node_id)
    }

    fn dismiss(&mut self, node_id: &[u8; 32]) {
        if self.drop_node(node_id) {
            self.resolve();
        }
    }

    /// True when the stored node still holds an active claim.
    ///
    /// Callers use this before [`SwarmView::drop_node`]. A backup that leaves
    /// the view cannot change the winner, so the active set stays as it is.
    fn holds_active(&self, node_id: &[u8; 32]) -> bool {
        self.by_node.get(node_id).is_some_and(|&pos| {
            self.nodes.get(pos).is_some_and(|node| {
                node.shards
                    .iter()
                    .any(|shard| shard.role == ShardRole::Active)
            })
        })
    }

    fn drop_node(&mut self, node_id: &[u8; 32]) -> bool {
        let Some(pos) = self.by_node.remove(node_id) else {
            return false;
        };
        self.nodes.swap_remove(pos);
        if pos < self.nodes.len() {
            let moved = self.nodes[pos].node_id;
            self.by_node.insert(moved, pos);
        }
        true
    }

    fn drop_expired(&mut self, now: u64) -> bool {
        let before = self.nodes.len();
        self.nodes.retain(|node| node.expires_unix > now);
        let changed = self.nodes.len() != before;
        if changed {
            self.reindex();
        }
        changed
    }

    fn reindex(&mut self) {
        self.by_node.clear();
        for (pos, node) in self.nodes.iter().enumerate() {
            self.by_node.entry(node.node_id).or_insert(pos);
        }
    }

    fn announcements(&self) -> Vec<Announcement> {
        self.nodes.clone()
    }

    /// Node that holds the active role after fencing resolution.
    pub fn active_node(&self, index: &str, shard_id: u32) -> Option<[u8; 32]> {
        self.actives
            .iter()
            .find(|active| active.1 == shard_id && active.0 == index)
            .map(|active| active.2)
    }

    /// Role currently assigned to a node for one shard, after fencing resolution.
    pub fn role(&self, index: &str, shard_id: u32, node_id: &[u8; 32]) -> Option<ShardRole> {
        self.nodes
            .iter()
            .find(|node| &node.node_id == node_id)?
            .shards
            .iter()
            .find(|shard| shard.index == index && shard.shard_id == shard_id)
            .map(|shard| shard.role)
    }

    fn resolve(&mut self) {
        let mut best: BTreeMap<(String, u32), (u64, [u8; 32])> = BTreeMap::new();
        for node in &self.nodes {
            for shard in &node.shards {
                if shard.role != ShardRole::Active {
                    continue;
                }
                let key = (shard.index.clone(), shard.shard_id);
                let replace = match best.get(&key) {
                    None => true,
                    Some((fencing, winner)) => {
                        shard.fencing > *fencing
                            || (shard.fencing == *fencing && node.node_id > *winner)
                    }
                };
                if replace {
                    best.insert(key, (shard.fencing, node.node_id));
                }
            }
        }
        for node in &mut self.nodes {
            for shard in &mut node.shards {
                if shard.role != ShardRole::Active {
                    continue;
                }
                let key = (shard.index.clone(), shard.shard_id);
                if let Some((_, winner)) = best.get(&key)
                    && node.node_id != *winner
                {
                    shard.role = ShardRole::Backup;
                }
            }
        }
        self.actives.clear();
        self.actives.reserve(best.len());
        for ((index, shard_id), (_, node)) in best {
            self.actives.push((index, shard_id, node));
        }
    }
}

/// True when replacing `existing` with `incoming` can change who holds an active role.
///
/// A backup claim does not. Resolve still runs when either side is active, so a node
/// that drops its active role, or a higher fencing token, is rebuilt.
fn claim_changes_winner(existing: &Announcement, incoming: &Announcement) -> bool {
    incoming
        .shards
        .iter()
        .any(|shard| shard.role == ShardRole::Active)
        || existing
            .shards
            .iter()
            .any(|shard| shard.role == ShardRole::Active)
}

/// True when `incoming` would put the same node back as active with a lower fencing token.
fn stale_active_replay(existing: &Announcement, incoming: &Announcement) -> bool {
    incoming.shards.iter().any(|incoming_shard| {
        incoming_shard.role == ShardRole::Active
            && existing.shards.iter().any(|prev| {
                prev.role == ShardRole::Active
                    && prev.index == incoming_shard.index
                    && prev.shard_id == incoming_shard.shard_id
                    && incoming_shard.fencing < prev.fencing
            })
    })
}

/// Local cache a query reads instead of waiting on multicast or the DHT.
///
/// Entries are sealed envelopes opened with the swarm secret. The retention
/// deadline is never later than the envelope expiry, and a read drops anything
/// already due. The active role is the highest fencing token still in the cache.
#[derive(Clone, Debug, Default)]
pub struct MembershipCache {
    view: SwarmView,
    valid_until: BTreeMap<[u8; 32], u64>,
}

impl MembershipCache {
    /// Verify, decrypt, and retain an envelope.
    ///
    /// A bad signature or a different secret returns an error and stores nothing.
    /// An envelope that is already expired is removed and not served.
    /// `ttl_secs` is clamped so the cache deadline cannot pass `expires_unix`.
    pub fn insert(
        &mut self,
        envelope: &Envelope,
        secret: &SwarmSecret,
        settings: &SwarmSettings,
        now: u64,
        ttl_secs: u64,
    ) -> Result<(), NetError> {
        let announcement = open(envelope, secret, settings)?;
        let node_id = announcement.node_id;
        if announcement.expires_unix <= now {
            self.valid_until.remove(&node_id);
            self.view.dismiss(&node_id);
            return Ok(());
        }
        self.view.observe(announcement, now);
        let Some(stored) = self.view.cached(&node_id) else {
            self.valid_until.remove(&node_id);
            return Ok(());
        };
        let valid_until = now.saturating_add(ttl_secs).min(stored.expires_unix);
        if valid_until <= now {
            self.valid_until.remove(&node_id);
            self.view.dismiss(&node_id);
            return Ok(());
        }
        self.valid_until.insert(node_id, valid_until);
        Ok(())
    }

    /// Announcement still inside its cache deadline and its envelope expiry.
    pub fn get(&mut self, node_id: &[u8; 32], now: u64) -> Option<Announcement> {
        self.purge(now);
        self.view.cached(node_id)
    }

    /// Cache deadline for a node that is still served. Never later than envelope expiry.
    pub fn valid_until(&mut self, node_id: &[u8; 32], now: u64) -> Option<u64> {
        self.purge(now);
        self.valid_until.get(node_id).copied()
    }

    /// Active node for a shard, recomputed from envelopes that have not expired.
    ///
    /// A previously cached winner is not returned once a higher fencing token is present.
    pub fn active_node(&mut self, index: &str, shard_id: u32, now: u64) -> Option<[u8; 32]> {
        self.purge(now);
        self.view.active_node(index, shard_id)
    }

    /// Resolved announcements a query can read without waiting on multicast or the DHT.
    ///
    /// Expired entries are dropped first. The active role is the highest fencing token
    /// still inside its deadline, not whichever envelope was inserted first.
    pub fn snapshot(&mut self, now: u64) -> Vec<Announcement> {
        self.purge(now);
        self.view.announcements()
    }

    /// Drop expired envelopes. The announcement task calls this; a query does not.
    pub fn refresh(&mut self, now: u64) {
        self.purge(now);
    }

    /// Active node from the last publish, without taking a write lock or touching the network.
    ///
    /// A node whose cache deadline or envelope expiry is at or before `now` is not returned.
    /// The id is the highest fencing token still inside that deadline.
    pub fn published_active(&self, index: &str, shard_id: u32, now: u64) -> Option<[u8; 32]> {
        let node_id = self.view.active_node(index, shard_id)?;
        let until = *self.valid_until.get(&node_id)?;
        if until <= now {
            return None;
        }
        let expires = self
            .view
            .nodes
            .iter()
            .find(|node| node.node_id == node_id)?
            .expires_unix;
        if expires <= now {
            return None;
        }
        Some(node_id)
    }

    fn purge(&mut self, now: u64) {
        let due: Vec<[u8; 32]> = self
            .valid_until
            .iter()
            .filter(|(_, until)| **until <= now)
            .map(|(id, _)| *id)
            .collect();
        let mut changed = false;
        for id in due {
            self.valid_until.remove(&id);
            changed |= self.view.drop_node(&id);
        }
        changed |= self.view.drop_expired(now);
        if changed {
            self.view.resolve();
        }
        let view = &self.view;
        self.valid_until
            .retain(|id, until| *until > now && view.contains(id));
    }
}

/// What one node heard on multicast and what it can gossip.
///
/// The heard-id set is a hash set so a refresh does not scan every envelope.
/// Query threads do not use this type; they read [`MembershipCache::snapshot`].
#[derive(Clone, Debug, Default)]
pub struct NodeMailbox {
    multicast: HashSet<[u8; 32]>,
    held_ids: HashSet<[u8; 32]>,
    held: Vec<Envelope>,
}

impl NodeMailbox {
    /// Record an envelope that arrived on the local multicast path.
    ///
    /// An unsigned or wrongly signed envelope is dropped and is not gossiped.
    pub fn hear_multicast(&mut self, envelope: Envelope) {
        if !signatures_valid(&envelope) {
            return;
        }
        self.multicast.insert(envelope.id());
        self.hold(envelope);
    }

    fn hold(&mut self, envelope: Envelope) {
        let id = envelope.id();
        if !self.held_ids.insert(id) {
            return;
        }
        self.held.push(envelope);
    }

    /// True when this node received the envelope on multicast.
    pub fn heard_on_multicast(&self, envelope: &Envelope) -> bool {
        self.multicast.contains(&envelope.id())
    }

    /// Take envelopes the peer holds that this node did not hear on multicast.
    pub fn gossip_from(&mut self, peer: &NodeMailbox) -> Vec<Envelope> {
        let mut delivered = Vec::new();
        for envelope in &peer.held {
            if !signatures_valid(envelope) {
                continue;
            }
            if self.heard_on_multicast(envelope) {
                continue;
            }
            if !self.held_ids.insert(envelope.id()) {
                continue;
            }
            self.held.push(envelope.clone());
            delivered.push(envelope.clone());
        }
        delivered
    }
}

/// In-process topic store. The topic is the swarm id. This is not a public DHT.
#[derive(Clone, Debug, Default)]
pub struct MemoryDht {
    topics: BTreeMap<[u8; 32], Vec<Vec<u8>>>,
}

impl MemoryDht {
    /// The DHT topic is the swarm id itself.
    pub fn topic(swarm_id: &[u8; 32]) -> [u8; 32] {
        *swarm_id
    }

    /// Store an opaque envelope under the swarm id.
    pub fn publish(&mut self, swarm_id: &[u8; 32], payload: Vec<u8>) {
        self.topics
            .entry(Self::topic(swarm_id))
            .or_default()
            .push(payload);
    }

    /// Payloads published for this swarm. Empty when the topic is unknown.
    pub fn fetch(&self, swarm_id: &[u8; 32]) -> Vec<Vec<u8>> {
        self.topics
            .get(&Self::topic(swarm_id))
            .cloned()
            .unwrap_or_default()
    }
}

/// Published membership. A query calls [`MembershipStore::load`] and does not wait
/// on multicast, gossip, or the DHT. Those run in [`MembershipStore::spawn_refresh`].
pub struct MembershipStore {
    current: RwLock<Arc<MembershipCache>>,
    dht_reads: AtomicU64,
}

impl MembershipStore {
    /// Empty cache.
    pub fn new() -> Self {
        Self {
            current: RwLock::new(Arc::new(MembershipCache::default())),
            dht_reads: AtomicU64::new(0),
        }
    }

    /// Query path. Clones an `Arc`. No sockets, no decrypt, no expiry scan.
    pub fn load(&self) -> Arc<MembershipCache> {
        Arc::clone(&self.current.read().expect("membership"))
    }

    /// How many times a refresh has read the DHT. A query does not increment this.
    pub fn dht_reads(&self) -> u64 {
        self.dht_reads.load(Ordering::Relaxed)
    }

    /// Background. Read the DHT topic, open envelopes, drop expired ones, publish.
    pub fn refresh_from_dht(
        &self,
        dht: &MemoryDht,
        swarm_id: &[u8; 32],
        secret: &SwarmSecret,
        settings: &SwarmSettings,
        now: u64,
        ttl_secs: u64,
    ) {
        self.dht_reads.fetch_add(1, Ordering::Relaxed);
        let payloads = dht.fetch(swarm_id);
        self.ingest(&payloads, secret, settings, now, ttl_secs);
    }

    /// Background. Install envelopes gossip delivered. Not used by [`Self::load`].
    pub fn apply_gossip(
        &self,
        delivered: &[Envelope],
        secret: &SwarmSecret,
        settings: &SwarmSettings,
        now: u64,
        ttl_secs: u64,
    ) {
        self.ingest(
            &delivered.iter().map(Envelope::to_bytes).collect::<Vec<_>>(),
            secret,
            settings,
            now,
            ttl_secs,
        );
    }

    fn ingest(
        &self,
        payloads: &[Vec<u8>],
        secret: &SwarmSecret,
        settings: &SwarmSettings,
        now: u64,
        ttl_secs: u64,
    ) {
        let mut next = (*self.load()).clone();
        for payload in payloads {
            if let Ok(envelope) = Envelope::from_bytes(payload) {
                let _ = next.insert(&envelope, secret, settings, now, ttl_secs);
            }
        }
        next.refresh(now);
        *self.current.write().expect("membership") = Arc::new(next);
    }

    /// Announcement and DHT refresh on a background task. A query never awaits this.
    pub fn spawn_refresh(
        self: &Arc<Self>,
        dht: Arc<Mutex<MemoryDht>>,
        secret: SwarmSecret,
        settings: SwarmSettings,
        ttl_secs: u64,
    ) -> tokio::task::JoinHandle<()> {
        let store = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                tick.tick().await;
                let Ok(swarm_id) = secret.swarm_id(&settings) else {
                    continue;
                };
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|elapsed| elapsed.as_secs())
                    .unwrap_or(0);
                let payloads = {
                    let guard = dht.lock().expect("dht");
                    store.dht_reads.fetch_add(1, Ordering::Relaxed);
                    guard.fetch(&swarm_id)
                };
                store.ingest(&payloads, &secret, &settings, now, ttl_secs);
            }
        })
    }
}

impl Default for MembershipStore {
    fn default() -> Self {
        Self::new()
    }
}

/// True when `index_name` does not occur in the opaque payload.
pub fn payload_hides_index(payload: &[u8], index_name: &str) -> bool {
    let needle = index_name.as_bytes();
    if needle.is_empty() || payload.len() < needle.len() {
        return true;
    }
    !payload.windows(needle.len()).any(|window| window == needle)
}

#[cfg(test)]
mod cache_query {
    use super::*;
    use std::time::Instant;

    #[test]
    fn query_load_does_not_read_the_dht() {
        let store = MembershipStore::new();
        let dht = MemoryDht::default();
        let secret = SwarmSecret::from_seed([9; 32]);
        let settings = SwarmSettings {
            suite: "pq1".into(),
            shard_count: 1,
            indexes: vec!["notes".into()],
            port: 1,
        };
        let swarm_id = secret.swarm_id(&settings).unwrap();
        assert_eq!(store.dht_reads(), 0);
        let loaded = store.load();
        assert!(loaded.published_active("notes", 0, 1).is_none());
        assert_eq!(store.dht_reads(), 0);

        let started = Instant::now();
        for _ in 0..100_000 {
            std::hint::black_box(store.load());
        }
        let elapsed = started.elapsed();
        assert_eq!(store.dht_reads(), 0);
        let ns = elapsed.as_nanos() as f64 / 100_000.0;
        assert!(ns < 50_000.0, "membership load took {ns:.1} ns");
        eprintln!(
            "membership load 100000 reads: {elapsed:?} ({ns:.1} ns/load); dht reads stayed 0"
        );

        store.refresh_from_dht(&dht, &swarm_id, &secret, &settings, 1, 60);
        assert_eq!(store.dht_reads(), 1);
        let _ = store.load();
        assert_eq!(store.dht_reads(), 1);
    }
}
