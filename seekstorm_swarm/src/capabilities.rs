//! Three rights, signed by the root and kept separate.
//!
//! Secret generation rotates the transport key and changes the shard count,
//! schema, and bucket prefix. Write is per shard. Round robin accepts a client
//! document and chooses a shard; it does not assign the docid. A public apikey
//! string is not a swarm certificate. Write does not imply round robin. A
//! listen certificate cannot promote. An expired certificate fails.

use std::sync::Mutex;

use crate::pq1::{
    self, DualSignature, EpochMac, HybridPublic, HybridSecret, OperatorSeed, Root, SwarmId,
    SwarmSettings, TransportKey,
};

/// Failure of a rights check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The suite field was absent.
    SuiteMissing,
    /// The suite field was empty and was not read as a classical algorithm.
    SuiteEmpty,
    /// The peer offered only classical algorithms.
    ClassicalOnly,
    /// The suite name is not `pq1`.
    SuiteRejected,
    /// One of the two signatures is missing.
    SignatureIncomplete,
    /// A signature did not verify.
    SignatureRejected,
    /// `now` is at or past the certificate expiry.
    Expired,
    /// The certificate does not carry the required right.
    RightDenied,
    /// A public apikey string is not a swarm certificate.
    NotACertificate,
    /// The record MAC does not match the epoch key in the writer certificate.
    MacRejected,
    /// The certificate was issued for a different swarm.
    SwarmMismatch,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = match self {
            Error::SuiteMissing => "suite missing",
            Error::SuiteEmpty => "suite empty",
            Error::ClassicalOnly => "classical-only suite rejected",
            Error::SuiteRejected => "suite is not pq1",
            Error::SignatureIncomplete => "both ML-DSA-65 and Ed25519 are required",
            Error::SignatureRejected => "signature rejected",
            Error::Expired => "certificate expired",
            Error::RightDenied => "right denied",
            Error::NotACertificate => "apikey is not a swarm certificate",
            Error::MacRejected => "record mac rejected",
            Error::SwarmMismatch => "swarm id mismatch",
        };
        f.write_str(text)
    }
}

impl std::error::Error for Error {}

fn map_suite(err: pq1::Error) -> Error {
    match err {
        pq1::Error::SuiteMissing => Error::SuiteMissing,
        pq1::Error::SuiteEmpty => Error::SuiteEmpty,
        pq1::Error::ClassicalOnly => Error::ClassicalOnly,
        _ => Error::SuiteRejected,
    }
}

fn map_signature(err: pq1::Error) -> Error {
    match err {
        pq1::Error::SignatureIncomplete => Error::SignatureIncomplete,
        pq1::Error::MacRejected => Error::MacRejected,
        _ => Error::SignatureRejected,
    }
}

/// Rights carried by one certificate. They do not imply each other.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rights {
    /// Rotate the transport key and change shard count, schema, and bucket prefix.
    pub generation: bool,
    /// Shards this certificate may write and promote.
    pub write_shards: Vec<u32>,
    /// Accept a client document and choose a shard. Does not assign a docid.
    pub round_robin: bool,
}

impl Rights {
    /// Write on one shard. Round robin stays off.
    pub fn write_shard(shard: u32) -> Self {
        Self {
            generation: false,
            write_shards: vec![shard],
            round_robin: false,
        }
    }

    /// Round robin only. Write stays empty.
    pub fn round_robin() -> Self {
        Self {
            generation: false,
            write_shards: Vec::new(),
            round_robin: true,
        }
    }

    /// Listen / backup. No generation, no write, no round robin.
    pub fn listen() -> Self {
        Self {
            generation: false,
            write_shards: Vec::new(),
            round_robin: false,
        }
    }

    /// Secret generation only.
    pub fn generation() -> Self {
        Self {
            generation: true,
            write_shards: Vec::new(),
            round_robin: false,
        }
    }

    /// Whether this certificate may write `shard`.
    pub fn can_write(&self, shard: u32) -> bool {
        self.write_shards.contains(&shard)
    }
}

/// Snapshot of a certificate whose dual signature has already been checked
/// for one root.
struct Installed {
    root: HybridPublic,
    suite: String,
    swarm_id: [u8; 32],
    node_public: HybridPublic,
    rights: Rights,
    epoch_key: [u8; 32],
    expires_unix: u64,
    signature: DualSignature,
    epoch: EpochMac,
}

impl Installed {
    fn matches(&self, root: &HybridPublic, certificate: &Certificate) -> bool {
        self.root == *root
            && self.suite == certificate.suite
            && self.swarm_id == certificate.swarm_id
            && self.node_public == certificate.node_public
            && self.rights == certificate.rights
            && self.epoch_key == certificate.epoch_key
            && self.expires_unix == certificate.expires_unix
            && self.signature == certificate.signature
    }

    fn capture(root: &HybridPublic, certificate: &Certificate) -> Result<Self, Error> {
        let epoch = EpochMac::new(&certificate.epoch_key).map_err(|_| Error::MacRejected)?;
        Ok(Self {
            root: root.clone(),
            suite: certificate.suite.clone(),
            swarm_id: certificate.swarm_id,
            node_public: certificate.node_public.clone(),
            rights: certificate.rights.clone(),
            epoch_key: certificate.epoch_key,
            expires_unix: certificate.expires_unix,
            signature: certificate.signature.clone(),
            epoch,
        })
    }
}

/// Certificate signed by the root. The epoch key of a writer lives here.
///
/// The dual signature is checked when the certificate is installed for that
/// root. Record authentication then uses the cached epoch key. Expiry is
/// checked on each use. A different root verifies the signature again.
pub struct Certificate {
    /// Swarm this certificate belongs to.
    pub swarm_id: [u8; 32],
    /// Suite name. Only `pq1` verifies.
    pub suite: String,
    /// Node public key. This is not the root key.
    pub node_public: HybridPublic,
    /// Separate rights.
    pub rights: Rights,
    /// Epoch key for HMAC-SHA384. Zero for a certificate that cannot write.
    pub epoch_key: [u8; 32],
    /// Unix seconds. The certificate is valid while `now < expires_unix`.
    pub expires_unix: u64,
    /// Root dual signature over the certificate body.
    pub signature: DualSignature,
    /// Parsed certificate and keyed HMAC. Empty until the first successful install.
    /// A clone starts empty so a mutated copy is verified again.
    installed: Mutex<Option<Installed>>,
}

impl Clone for Certificate {
    fn clone(&self) -> Self {
        Self {
            swarm_id: self.swarm_id,
            suite: self.suite.clone(),
            node_public: self.node_public.clone(),
            rights: self.rights.clone(),
            epoch_key: self.epoch_key,
            expires_unix: self.expires_unix,
            signature: self.signature.clone(),
            installed: Mutex::new(None),
        }
    }
}

impl PartialEq for Certificate {
    fn eq(&self, other: &Self) -> bool {
        self.swarm_id == other.swarm_id
            && self.suite == other.suite
            && self.node_public == other.node_public
            && self.rights == other.rights
            && self.epoch_key == other.epoch_key
            && self.expires_unix == other.expires_unix
            && self.signature == other.signature
    }
}

impl std::fmt::Debug for Certificate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Certificate")
            .field("swarm_id", &self.swarm_id)
            .field("suite", &self.suite)
            .field("node_public", &self.node_public)
            .field("rights", &self.rights)
            .field("expires_unix", &self.expires_unix)
            .field("signature", &self.signature)
            .finish_non_exhaustive()
    }
}

/// Node credential. The root private key is not in here.
#[derive(Clone, Debug)]
pub struct Credential {
    /// Node ML-DSA-65 and Ed25519 secret.
    pub secret: HybridSecret,
    /// Certificate for [`Self::secret`].
    pub certificate: Certificate,
}

/// Offline root that issues credentials. Shard nodes receive [`Credential`] only.
pub struct Authority {
    root: Root,
    seed: OperatorSeed,
    settings: SwarmSettings,
    transport: TransportKey,
    epoch_key: [u8; 32],
}

impl Authority {
    /// Generate a root, an operator seed, and a transport key.
    ///
    /// The seed comes from the OS CSPRNG. `settings.suite` must be `pq1`.
    pub fn generate(settings: SwarmSettings) -> Result<Self, Error> {
        pq1::accept_suite(Some(settings.suite.as_str())).map_err(map_suite)?;
        let mut epoch_key = [0u8; 32];
        getrandom::fill(&mut epoch_key).expect("OS CSPRNG");
        Ok(Self {
            root: Root::generate(),
            seed: OperatorSeed::from_os(),
            settings,
            transport: TransportKey::generate(),
            epoch_key,
        })
    }

    /// Root public key. The private key stays in this authority.
    pub fn public_key(&self) -> HybridPublic {
        self.root.public_key()
    }

    /// Operator seed. Independent of any passphrase.
    pub fn seed(&self) -> &OperatorSeed {
        &self.seed
    }

    /// Settings bound into the swarm id.
    pub fn settings(&self) -> &SwarmSettings {
        &self.settings
    }

    /// Swarm id of the current settings and seed.
    pub fn swarm_id(&self) -> SwarmId {
        pq1::swarm_id(&self.seed, &self.settings)
    }

    /// Current transport key.
    pub fn transport(&self) -> &TransportKey {
        &self.transport
    }

    /// Epoch key placed in write certificates.
    pub fn epoch_key(&self) -> &[u8; 32] {
        &self.epoch_key
    }

    /// Issue a node credential. The root secret is not copied into it.
    pub fn issue(&self, rights: Rights, expires_unix: u64) -> Result<Credential, Error> {
        let secret = HybridSecret::generate();
        let epoch_key = if rights.write_shards.is_empty() {
            [0u8; 32]
        } else {
            self.epoch_key
        };
        let mut certificate = Certificate {
            swarm_id: *self.swarm_id().as_bytes(),
            suite: pq1::SUITE.to_string(),
            node_public: secret.public_key(),
            rights,
            epoch_key,
            expires_unix,
            signature: DualSignature {
                mldsa: Vec::new(),
                ed25519: Vec::new(),
            },
            installed: Mutex::new(None),
        };
        certificate.signature = self.root.sign(&certificate_message(&certificate));
        Ok(Credential {
            secret,
            certificate,
        })
    }
}

/// Published swarm knobs a generation certificate is allowed to change.
#[derive(Clone, Debug)]
pub struct SwarmControl {
    /// Common transport key.
    pub transport: TransportKey,
    /// Shard count.
    pub shard_count: u32,
    /// Schema text.
    pub schema: String,
    /// Bucket prefix.
    pub bucket_prefix: String,
}

impl SwarmControl {
    /// Snapshot the authority's current transport key and settings.
    pub fn from_authority(authority: &Authority) -> Self {
        Self {
            transport: authority.transport.clone(),
            shard_count: authority.settings.shard_count,
            schema: authority.settings.schema.clone(),
            bucket_prefix: authority.settings.bucket_prefix.clone(),
        }
    }
}

/// A client document placed on one shard. The docid is not assigned here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    /// Shard chosen by round robin.
    pub shard: u32,
    /// Document bytes.
    pub body: Vec<u8>,
}

/// One appended oplog record. The active assigned `docid`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    /// Shard the record belongs to.
    pub shard: u32,
    /// Sequence number.
    pub seq: u64,
    /// Docid assigned by the active writer.
    pub docid: u64,
    /// Document bytes.
    pub body: Vec<u8>,
    /// HMAC-SHA384 under the writer epoch key.
    pub mac: [u8; 48],
}

/// In-memory shard log used by the rights checks.
#[derive(Clone, Debug)]
pub struct ShardLog {
    /// Next docid the active will assign.
    pub next_docid: u64,
    /// Next sequence number.
    pub next_seq: u64,
    /// Current fencing token. Promote advances it by one.
    pub fencing: u64,
    /// Records appended by a writer.
    pub records: Vec<Record>,
}

impl Default for ShardLog {
    fn default() -> Self {
        Self::new()
    }
}

impl ShardLog {
    /// Empty log. The first docid and seq are 1.
    pub fn new() -> Self {
        Self {
            next_docid: 1,
            next_seq: 1,
            fencing: 0,
            records: Vec::new(),
        }
    }
}

/// Records a listener has applied.
#[derive(Clone, Debug, Default)]
pub struct ListenerLog {
    /// Records accepted from a writer certificate.
    pub applied: Vec<Record>,
}

/// Promote request signed by the node key named in the certificate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Promote {
    /// Shard to promote.
    pub shard: u32,
    /// Fencing token the signer wants to take.
    pub fencing: u64,
    /// Dual signature over the promote message.
    pub signature: DualSignature,
}

/// Verify a certificate: both root signatures, suite `pq1`, swarm id, and expiry.
///
/// The dual signature and the parsed epoch key are cached on `certificate`
/// for the root that verified them. A later call re-checks expiry and does
/// not verify the signatures again unless the certificate or the root changed.
pub fn verify_certificate(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
) -> Result<(), Error> {
    let _epoch = install_certificate(root, certificate, expected_swarm, now)?;
    Ok(())
}

fn install_certificate(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
) -> Result<EpochMac, Error> {
    pq1::accept_suite(Some(certificate.suite.as_str())).map_err(map_suite)?;
    if certificate.swarm_id != *expected_swarm {
        return Err(Error::SwarmMismatch);
    }
    let mut installed = certificate.installed.lock().expect("certificate cache");
    if installed
        .as_ref()
        .is_none_or(|cached| !cached.matches(root, certificate))
    {
        pq1::verify_dual(
            root,
            &certificate_message(certificate),
            &certificate.signature,
        )
        .map_err(map_signature)?;
        *installed = Some(Installed::capture(root, certificate)?);
    }
    if now >= certificate.expires_unix {
        return Err(Error::Expired);
    }
    Ok(installed
        .as_ref()
        .expect("certificate was just installed")
        .epoch
        .clone())
}

/// A public apikey is not a swarm certificate.
pub fn certificate_from_apikey(apikey: &str) -> Result<Certificate, Error> {
    let _ = apikey;
    Err(Error::NotACertificate)
}

/// Round robin places `body` on one shard and does not assign a docid.
pub fn place(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
    shard_count: u32,
    cursor: u32,
    body: &[u8],
) -> Result<Placement, Error> {
    verify_certificate(root, certificate, expected_swarm, now)?;
    if !certificate.rights.round_robin || shard_count == 0 {
        return Err(Error::RightDenied);
    }
    Ok(Placement {
        shard: cursor % shard_count,
        body: body.to_vec(),
    })
}

/// Shards a write-only certificate may index.
///
/// Round robin is not implied. Shards outside `write_shards` are not targets.
pub fn spread_targets(certificate: &Certificate, shard_count: u32) -> Result<Vec<u32>, Error> {
    if certificate.rights.round_robin || shard_count == 0 {
        return Err(Error::RightDenied);
    }
    let mut shards: Vec<u32> = certificate
        .rights
        .write_shards
        .iter()
        .copied()
        .filter(|shard| *shard < shard_count)
        .collect();
    shards.sort_unstable();
    shards.dedup();
    if shards.is_empty() {
        return Err(Error::RightDenied);
    }
    Ok(shards)
}

/// Append a record on `shard`. Without the write right, nothing is appended.
pub fn append_record(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
    shard: u32,
    body: &[u8],
    log: &mut ShardLog,
) -> Result<Record, Error> {
    let epoch = install_certificate(root, certificate, expected_swarm, now)?;
    if !certificate.rights.can_write(shard) {
        return Err(Error::RightDenied);
    }
    push_record(&epoch, shard, body, log)
}

/// Active accepts a placement only when the placer has round robin and the
/// writer has write on that shard. The active assigns the docid.
pub fn accept_placement(
    root: &HybridPublic,
    writer: &Certificate,
    placer: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
    placement: &Placement,
    log: &mut ShardLog,
) -> Result<Record, Error> {
    let epoch = install_certificate(root, writer, expected_swarm, now)?;
    verify_certificate(root, placer, expected_swarm, now)?;
    if !placer.rights.round_robin || !writer.rights.can_write(placement.shard) {
        return Err(Error::RightDenied);
    }
    push_record(&epoch, placement.shard, &placement.body, log)
}

fn push_record(
    epoch: &EpochMac,
    shard: u32,
    body: &[u8],
    log: &mut ShardLog,
) -> Result<Record, Error> {
    let docid = log.next_docid;
    let seq = log.next_seq;
    let canonical = record_canonical(shard, seq, docid, body);
    let mac = epoch.tag(&canonical);
    let record = Record {
        shard,
        seq,
        docid,
        body: body.to_vec(),
        mac,
    };
    log.next_docid = log.next_docid.saturating_add(1);
    log.next_seq = log.next_seq.saturating_add(1);
    log.records.push(record.clone());
    Ok(record)
}

/// Listener applies `record` when the writer certificate is valid for that
/// shard and both of its signatures verify. The listener does not need write.
pub fn apply_listener(
    root: &HybridPublic,
    listener: &Certificate,
    writer: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
    record: &Record,
    applied: &mut ListenerLog,
) -> Result<(), Error> {
    verify_certificate(root, listener, expected_swarm, now)?;
    let epoch = install_certificate(root, writer, expected_swarm, now)?;
    if !writer.rights.can_write(record.shard) {
        return Err(Error::RightDenied);
    }
    let canonical = record_canonical(record.shard, record.seq, record.docid, &record.body);
    epoch
        .verify(&canonical, &record.mac)
        .map_err(|_| Error::MacRejected)?;
    applied.applied.push(record.clone());
    Ok(())
}

/// Sign a promote request with the node secret.
pub fn sign_promote(secret: &HybridSecret, shard: u32, fencing: u64) -> Promote {
    Promote {
        shard,
        fencing,
        signature: secret.sign(&promote_message(shard, fencing)),
    }
}

/// Promote `shard`. A listen certificate is rejected even when its signature verifies.
pub fn promote(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
    request: &Promote,
    log: &mut ShardLog,
) -> Result<u64, Error> {
    verify_certificate(root, certificate, expected_swarm, now)?;
    pq1::verify_dual(
        &certificate.node_public,
        &promote_message(request.shard, request.fencing),
        &request.signature,
    )
    .map_err(map_signature)?;
    if !certificate.rights.can_write(request.shard) {
        return Err(Error::RightDenied);
    }
    let next = log.fencing.saturating_add(1);
    if request.fencing != next {
        return Err(Error::RightDenied);
    }
    log.fencing = next;
    Ok(next)
}

/// Rotate the transport key. Requires the generation right.
pub fn rotate_transport(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
    control: &mut SwarmControl,
) -> Result<(), Error> {
    require_generation(root, certificate, expected_swarm, now)?;
    control.transport = TransportKey::generate();
    Ok(())
}

/// Change the shard count. Requires the generation right.
pub fn set_shard_count(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
    control: &mut SwarmControl,
    shard_count: u32,
) -> Result<(), Error> {
    require_generation(root, certificate, expected_swarm, now)?;
    if shard_count == 0 {
        return Err(Error::RightDenied);
    }
    control.shard_count = shard_count;
    Ok(())
}

/// Change the schema. Requires the generation right.
pub fn set_schema(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
    control: &mut SwarmControl,
    schema: &str,
) -> Result<(), Error> {
    require_generation(root, certificate, expected_swarm, now)?;
    control.schema = schema.to_string();
    Ok(())
}

/// Change the bucket prefix. Requires the generation right.
pub fn set_bucket_prefix(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
    control: &mut SwarmControl,
    bucket_prefix: &str,
) -> Result<(), Error> {
    require_generation(root, certificate, expected_swarm, now)?;
    control.bucket_prefix = bucket_prefix.to_string();
    Ok(())
}

fn require_generation(
    root: &HybridPublic,
    certificate: &Certificate,
    expected_swarm: &[u8; 32],
    now: u64,
) -> Result<(), Error> {
    verify_certificate(root, certificate, expected_swarm, now)?;
    if certificate.rights.generation {
        Ok(())
    } else {
        Err(Error::RightDenied)
    }
}

fn certificate_message(certificate: &Certificate) -> Vec<u8> {
    let public = certificate.node_public.to_bytes();
    let rights = rights_bytes(&certificate.rights);
    let mut out = Vec::new();
    out.extend_from_slice(b"pq1-cert");
    out.extend_from_slice(certificate.suite.as_bytes());
    out.push(0);
    out.extend_from_slice(&certificate.swarm_id);
    out.extend_from_slice(&public);
    out.extend_from_slice(&rights);
    out.extend_from_slice(&certificate.epoch_key);
    out.extend_from_slice(&certificate.expires_unix.to_le_bytes());
    out
}

fn rights_bytes(rights: &Rights) -> Vec<u8> {
    let mut shards = rights.write_shards.clone();
    shards.sort_unstable();
    shards.dedup();
    let mut out = Vec::new();
    out.push(u8::from(rights.generation));
    out.push(u8::from(rights.round_robin));
    let count = u32::try_from(shards.len()).expect("shard list fits u32");
    out.extend_from_slice(&count.to_le_bytes());
    for shard in shards {
        out.extend_from_slice(&shard.to_le_bytes());
    }
    out
}

fn record_canonical(shard: u32, seq: u64, docid: u64, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"pq1-record");
    out.extend_from_slice(&shard.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&docid.to_le_bytes());
    let len = u64::try_from(body.len()).expect("body length fits u64");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(body);
    out
}

fn promote_message(shard: u32, fencing: u64) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"pq1-promote");
    out.extend_from_slice(&shard.to_le_bytes());
    out.extend_from_slice(&fencing.to_le_bytes());
    out
}
