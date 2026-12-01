//! Suite `pq1`.
//!
//! `pq1` is mandatory and hybrid. ML-DSA-65 and Ed25519 must both verify.
//! A session is an ephemeral ML-KEM-768 share and an ephemeral X25519 share,
//! fed together into HKDF-SHA384 and then AES-256-GCM. A missing suite, a
//! classical-only offer, or a single signature is rejected.
//!
//! The operator seed is 256 bits from the operating system CSPRNG. It is not
//! derived from a passphrase. Argon2id stretches a passphrase only to wrap the
//! root private key at rest.

use aes_gcm::aead::consts::U12;
use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, KeyInit, Nonce};
use argon2::{Algorithm, Argon2, Params, Version};
use ed25519_dalek::{Signature as EdSignature, VerifyingKey as EdPublic};
use ed25519_dalek::{Signer as EdSigner, SigningKey as EdSecret, Verifier as EdVerifier};
use hkdf::Hkdf;
use hmac::{Hmac, KeyInit as MacKeyInit, Mac};
use ml_dsa::{
    EncodedSignature, EncodedVerifyingKey, Generate, KeyExport as DsaExport, Keypair as DsaKeypair,
    MlDsa65, Seed, Signature as DsaSignature, Signer as DsaSigner, SigningKey as DsaSecret,
    Verifier as DsaVerifier, VerifyingKey as DsaPublic,
};
use ml_kem::kem::{Decapsulate, Encapsulate, Kem, Key as KemKey, KeyExport as KemExport};
use ml_kem::{EncapsulationKey, MlKem768};
use sha2::Sha384;
use shake::Shake256;
use shake::{ExtendableOutput, Update, XofReader};
use x25519_dalek::{EphemeralSecret, PublicKey as X25519Public};
use zeroize::Zeroize;

/// Suite name that every accepted peer must offer.
pub const SUITE: &str = "pq1";

const ROOT_AAD: &[u8] = b"pq1-root";
const NODE_AAD: &[u8] = b"pq1-node";
const ANNOUNCE_AAD: &[u8] = b"pq1-announce";
const SESSION_AAD: &[u8] = b"pq1-session";
const SESSION_INFO: &[u8] = b"pq1-session";
const SESSION_SALT: &[u8] = b"pq1";

/// Failure of a `pq1` check. A session key is never returned alongside these.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The suite field was absent. It is not read as a classical algorithm.
    SuiteMissing,
    /// The suite field was empty. It is not read as a classical algorithm.
    SuiteEmpty,
    /// The peer offered only classical algorithms.
    ClassicalOnly,
    /// The suite name is not [`SUITE`].
    SuiteRejected,
    /// ML-DSA-65 or Ed25519 was missing.
    SignatureIncomplete,
    /// A present signature did not verify.
    SignatureRejected,
    /// ML-KEM-768 or X25519 was missing, so no session key was derived.
    HandshakeIncomplete,
    /// AES-256-GCM authentication failed.
    DecryptFailed,
    /// HMAC-SHA384 did not match the epoch key.
    MacRejected,
    /// The commit signatures do not cover this generation hash and seq range.
    CommitRejected,
    /// Argon2id wrapping key did not open the root private key.
    PassphraseRejected,
    /// The sealed bytes are not a `pq1` object.
    EnvelopeRejected,
    /// Key bytes failed validation.
    KeyRejected,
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
            Error::HandshakeIncomplete => "ML-KEM-768 and X25519 are both required",
            Error::DecryptFailed => "decryption failed",
            Error::MacRejected => "record mac rejected",
            Error::CommitRejected => "commit signature rejected",
            Error::PassphraseRejected => "passphrase rejected",
            Error::EnvelopeRejected => "envelope rejected",
            Error::KeyRejected => "key rejected",
        };
        f.write_str(text)
    }
}

impl std::error::Error for Error {}

fn os_random<const N: usize>() -> [u8; N] {
    let mut buf = [0u8; N];
    getrandom::fill(&mut buf).expect("OS CSPRNG");
    buf
}

fn shake256<const N: usize>(parts: &[&[u8]]) -> [u8; N] {
    let mut hasher = Shake256::default();
    for part in parts {
        hasher.update(part);
    }
    let mut out = [0u8; N];
    hasher.finalize_xof().read(&mut out);
    out
}

/// 256-bit operator seed from the operating system CSPRNG.
///
/// There is no constructor from a passphrase. [`Root::seal`] uses Argon2id
/// only as a wrapping key for the root private key.
#[derive(Clone, PartialEq, Eq, Zeroize)]
pub struct OperatorSeed([u8; 32]);

impl Drop for OperatorSeed {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl std::fmt::Debug for OperatorSeed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OperatorSeed([redacted])")
    }
}

impl OperatorSeed {
    /// Draw 256 bits from the operating system CSPRNG.
    pub fn from_os() -> Self {
        Self(os_random())
    }

    /// Rebuild a seed that was already drawn. This does not hash a passphrase.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Borrow the 32 seed bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// SHAKE256 identity of a swarm. A different suite is a different swarm.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SwarmId([u8; 32]);

impl std::fmt::Debug for SwarmId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl SwarmId {
    /// Borrow the 32-byte id.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// Settings bound into [`swarm_id`]. The canonical text includes the suite name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwarmSettings {
    /// Suite name. Empty stays empty and is not rewritten to a classical algorithm.
    pub suite: String,
    /// Number of shards.
    pub shard_count: u32,
    /// Index names. Membership is not part of the settings.
    pub indices: Vec<String>,
    /// Listen port.
    pub port: u16,
    /// Index schema text.
    pub schema: String,
    /// Object-storage prefix.
    pub bucket_prefix: String,
}

impl SwarmSettings {
    /// Settings whose suite is [`SUITE`].
    pub fn pq1(shard_count: u32, port: u16) -> Self {
        Self {
            suite: SUITE.to_string(),
            shard_count,
            indices: Vec::new(),
            port,
            schema: String::new(),
            bucket_prefix: String::new(),
        }
    }

    /// Canonical text. The suite name is written as given.
    pub fn canonical(&self) -> String {
        let mut indices = self.indices.clone();
        indices.sort();
        let mut out = String::new();
        out.push_str("suite=");
        out.push_str(&self.suite);
        out.push('\n');
        out.push_str("shards=");
        out.push_str(&self.shard_count.to_string());
        out.push('\n');
        out.push_str("port=");
        out.push_str(&self.port.to_string());
        out.push('\n');
        out.push_str("bucket=");
        out.push_str(&self.bucket_prefix);
        out.push('\n');
        out.push_str("schema=");
        out.push_str(&self.schema);
        out.push('\n');
        for index in indices {
            out.push_str("index=");
            out.push_str(&index);
            out.push('\n');
        }
        out
    }
}

/// SHAKE256 of the suite name, the operator seed, and the canonical settings.
///
/// The same seed with another suite name produces another id. This function
/// does not accept the peer: [`accept_suite`] does that.
pub fn swarm_id(seed: &OperatorSeed, settings: &SwarmSettings) -> SwarmId {
    let canonical = settings.canonical();
    SwarmId(shake256(&[
        settings.suite.as_bytes(),
        &[0],
        seed.as_bytes(),
        &[0],
        canonical.as_bytes(),
    ]))
}

/// Accept only suite `pq1`.
///
/// `None` and `Some("")` are rejected and are not treated as a classical
/// algorithm. Names such as `classical` or `ed25519` are classical-only.
pub fn accept_suite(suite: Option<&str>) -> Result<(), Error> {
    match suite {
        None => Err(Error::SuiteMissing),
        Some("") => Err(Error::SuiteEmpty),
        Some(SUITE) => Ok(()),
        Some("classical" | "ed25519" | "x25519" | "aes-gcm" | "p256" | "rsa") => {
            Err(Error::ClassicalOnly)
        }
        Some(_) => Err(Error::SuiteRejected),
    }
}

/// ML-DSA-65 signature and Ed25519 signature over the same bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DualSignature {
    /// ML-DSA-65 signature bytes. Empty means the post-quantum half is missing.
    pub mldsa: Vec<u8>,
    /// Ed25519 signature bytes. Empty means the classical half is missing.
    pub ed25519: Vec<u8>,
}

/// Node or root secret: ML-DSA-65 together with Ed25519.
pub struct HybridSecret {
    mldsa: DsaSecret<MlDsa65>,
    ed25519: EdSecret,
}

impl std::fmt::Debug for HybridSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HybridSecret([redacted])")
    }
}

impl Clone for HybridSecret {
    fn clone(&self) -> Self {
        Self::from_bytes(&self.to_bytes()).expect("secret bytes round-trip")
    }
}

/// Public half of a [`HybridSecret`].
#[derive(Clone, Debug, PartialEq)]
pub struct HybridPublic {
    mldsa: DsaPublic<MlDsa65>,
    ed25519: EdPublic,
}

impl HybridSecret {
    /// Draw both halves from the operating system CSPRNG.
    pub fn generate() -> Self {
        let mldsa = DsaSecret::<MlDsa65>::generate();
        let mut ed_seed = os_random::<32>();
        let ed25519 = EdSecret::from_bytes(&ed_seed);
        ed_seed.zeroize();
        Self { mldsa, ed25519 }
    }

    /// Public ML-DSA-65 and Ed25519 keys.
    pub fn public_key(&self) -> HybridPublic {
        HybridPublic {
            mldsa: DsaKeypair::verifying_key(&self.mldsa),
            ed25519: self.ed25519.verifying_key(),
        }
    }

    /// Sign with both algorithms. Neither half is optional.
    pub fn sign(&self, message: &[u8]) -> DualSignature {
        let mldsa = DsaSigner::sign(&self.mldsa, message).encode();
        let ed25519 = EdSigner::sign(&self.ed25519, message);
        DualSignature {
            mldsa: mldsa.as_slice().to_vec(),
            ed25519: ed25519.to_bytes().to_vec(),
        }
    }

    /// 32-byte ML-DSA seed followed by the 32-byte Ed25519 seed.
    pub fn to_bytes(&self) -> [u8; 64] {
        let mut out = [0u8; 64];
        out[..32].copy_from_slice(DsaExport::to_bytes(&self.mldsa).as_slice());
        out[32..].copy_from_slice(&self.ed25519.to_bytes());
        out
    }

    /// Restore a secret from [`Self::to_bytes`].
    pub fn from_bytes(bytes: &[u8; 64]) -> Result<Self, Error> {
        let seed = Seed::try_from(&bytes[..32]).map_err(|_| Error::KeyRejected)?;
        let mldsa = DsaSecret::<MlDsa65>::from_seed(&seed);
        let mut ed_seed = [0u8; 32];
        ed_seed.copy_from_slice(&bytes[32..]);
        let ed25519 = EdSecret::from_bytes(&ed_seed);
        ed_seed.zeroize();
        Ok(Self { mldsa, ed25519 })
    }
}

impl HybridPublic {
    /// Length-prefixed ML-DSA-65 key followed by the 32-byte Ed25519 key.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mldsa = DsaExport::to_bytes(&self.mldsa);
        let ed = self.ed25519.to_bytes();
        let len = u32::try_from(mldsa.len()).expect("verifying key length fits u32");
        let mut out = Vec::with_capacity(4 + mldsa.len() + ed.len());
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(mldsa.as_slice());
        out.extend_from_slice(&ed);
        out
    }

    /// Inverse of [`Self::to_bytes`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() < 4 {
            return Err(Error::KeyRejected);
        }
        let len = usize::try_from(u32::from_le_bytes(
            bytes[..4].try_into().map_err(|_| Error::KeyRejected)?,
        ))
        .map_err(|_| Error::KeyRejected)?;
        let rest = &bytes[4..];
        if rest.len() != len.saturating_add(32) {
            return Err(Error::KeyRejected);
        }
        let mldsa_bytes = EncodedVerifyingKey::<MlDsa65>::try_from(&rest[..len])
            .map_err(|_| Error::KeyRejected)?;
        let mldsa = DsaPublic::<MlDsa65>::decode(&mldsa_bytes);
        let mut ed = [0u8; 32];
        ed.copy_from_slice(&rest[len..]);
        let ed25519 = EdPublic::from_bytes(&ed).map_err(|_| Error::KeyRejected)?;
        Ok(Self { mldsa, ed25519 })
    }
}

/// Verify ML-DSA-65 and Ed25519. One missing or invalid half rejects the message.
pub fn verify_dual(
    public: &HybridPublic,
    message: &[u8],
    signature: &DualSignature,
) -> Result<(), Error> {
    if signature.mldsa.is_empty() || signature.ed25519.is_empty() {
        return Err(Error::SignatureIncomplete);
    }
    let mldsa_ok = verify_mldsa(&public.mldsa, message, &signature.mldsa);
    let ed_ok = verify_ed25519(&public.ed25519, message, &signature.ed25519);
    if mldsa_ok && ed_ok {
        Ok(())
    } else {
        Err(Error::SignatureRejected)
    }
}

fn verify_mldsa(public: &DsaPublic<MlDsa65>, message: &[u8], signature: &[u8]) -> bool {
    let Ok(encoded) = EncodedSignature::<MlDsa65>::try_from(signature) else {
        return false;
    };
    let Some(decoded) = DsaSignature::<MlDsa65>::decode(&encoded) else {
        return false;
    };
    DsaVerifier::verify(public, message, &decoded).is_ok()
}

fn verify_ed25519(public: &EdPublic, message: &[u8], signature: &[u8]) -> bool {
    let Ok(decoded) = EdSignature::from_slice(signature) else {
        return false;
    };
    EdVerifier::verify(public, message, &decoded).is_ok()
}

/// Offline root. The private key is not placed in shard-node credentials.
pub struct Root {
    secret: HybridSecret,
}

impl std::fmt::Debug for Root {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Root([redacted])")
    }
}

/// Root private key sealed with AES-256-GCM.
///
/// The AES key is Argon2id of a passphrase. The swarm seed is not an output
/// of that hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedRoot {
    /// Argon2id salt.
    pub salt: [u8; 16],
    /// AES-256-GCM nonce.
    pub nonce: [u8; 12],
    /// Ciphertext and tag of the 64-byte hybrid root secret.
    pub ciphertext: Vec<u8>,
}

impl Root {
    /// Generate a fresh ML-DSA-65 and Ed25519 root.
    pub fn generate() -> Self {
        Self {
            secret: HybridSecret::generate(),
        }
    }

    /// Public half used to verify certificates and envelopes.
    pub fn public_key(&self) -> HybridPublic {
        self.secret.public_key()
    }

    /// Dual signature over `message`.
    pub fn sign(&self, message: &[u8]) -> DualSignature {
        self.secret.sign(message)
    }

    /// Seal the private key. `passphrase` does not become the swarm seed.
    pub fn seal(&self, passphrase: &str) -> Result<SealedRoot, Error> {
        let salt = os_random::<16>();
        let nonce = os_random::<12>();
        let mut key = argon2id_key(passphrase, &salt)?;
        let mut plaintext = self.secret.to_bytes();
        let ciphertext = seal_aes(&key, &nonce, ROOT_AAD, &plaintext)?;
        key.zeroize();
        plaintext.zeroize();
        Ok(SealedRoot {
            salt,
            nonce,
            ciphertext,
        })
    }

    /// Open a key sealed by [`Self::seal`]. A wrong passphrase does not reveal it.
    pub fn unseal(sealed: &SealedRoot, passphrase: &str) -> Result<Self, Error> {
        let mut key = argon2id_key(passphrase, &sealed.salt)?;
        let opened = open_aes(&key, &sealed.nonce, ROOT_AAD, &sealed.ciphertext);
        key.zeroize();
        let mut plaintext = opened.map_err(|_| Error::PassphraseRejected)?;
        if plaintext.len() != 64 {
            plaintext.zeroize();
            return Err(Error::EnvelopeRejected);
        }
        let mut bytes = [0u8; 64];
        bytes.copy_from_slice(&plaintext);
        plaintext.zeroize();
        let secret = HybridSecret::from_bytes(&bytes)?;
        bytes.zeroize();
        Ok(Self { secret })
    }
}

fn argon2id_key(passphrase: &str, salt: &[u8]) -> Result<[u8; 32], Error> {
    let params = Params::new(19_456, 2, 1, Some(32)).map_err(|_| Error::KeyRejected)?;
    let argon = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let mut key = [0u8; 32];
    argon
        .hash_password_into(passphrase.as_bytes(), salt, &mut key)
        .map_err(|_| Error::KeyRejected)?;
    Ok(key)
}

/// HMAC-SHA384 already keyed by an epoch key.
///
/// Construct this when a certificate is installed. [`Self::tag`] and
/// [`Self::verify`] do not re-key, do not verify a certificate, do not generate
/// a root, and do not run Argon2id.
#[derive(Clone)]
pub struct EpochMac {
    keyed: Hmac<Sha384>,
}

impl EpochMac {
    /// Absorb `epoch_key` once. An empty key is rejected.
    pub fn new(epoch_key: &[u8]) -> Result<Self, Error> {
        if epoch_key.is_empty() {
            return Err(Error::MacRejected);
        }
        let keyed = <Hmac<Sha384> as MacKeyInit>::new_from_slice(epoch_key)
            .map_err(|_| Error::MacRejected)?;
        Ok(Self { keyed })
    }

    /// HMAC-SHA384 of one oplog record.
    pub fn tag(&self, canonical: &[u8]) -> [u8; 48] {
        let mut mac = self.keyed.clone();
        Mac::update(&mut mac, canonical);
        let bytes = mac.finalize().into_bytes();
        let mut out = [0u8; 48];
        out.copy_from_slice(&bytes);
        out
    }

    /// Check a tag produced by [`Self::tag`] under this same epoch key.
    pub fn verify(&self, canonical: &[u8], mac: &[u8]) -> Result<(), Error> {
        let mut hasher = self.keyed.clone();
        Mac::update(&mut hasher, canonical);
        hasher.verify_slice(mac).map_err(|_| Error::MacRejected)
    }
}

fn with_cached_epoch<R>(
    epoch_key: &[u8],
    use_mac: impl FnOnce(&EpochMac) -> R,
) -> Result<R, Error> {
    use std::sync::{Mutex, OnceLock};
    if epoch_key.is_empty() {
        return Err(Error::MacRejected);
    }
    type EpochMacCache = Mutex<Vec<(Vec<u8>, EpochMac)>>;
    static CACHE: OnceLock<EpochMacCache> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(Vec::with_capacity(8)));
    let mut guard = cache.lock().expect("epoch mac cache");
    if let Some(position) = guard.iter().position(|(key, _)| key == epoch_key) {
        let mac = guard[position].1.clone();
        drop(guard);
        return Ok(use_mac(&mac));
    }
    let mac = EpochMac::new(epoch_key)?;
    if guard.len() == 8 {
        guard.remove(0);
    }
    guard.push((epoch_key.to_vec(), mac.clone()));
    drop(guard);
    Ok(use_mac(&mac))
}

/// HMAC-SHA384 of one oplog record under the epoch key.
///
/// The keyed HMAC is cached for this process. This does not sign with ML-DSA.
pub fn record_mac(epoch_key: &[u8], canonical: &[u8]) -> Result<[u8; 48], Error> {
    with_cached_epoch(epoch_key, |mac| mac.tag(canonical))
}

/// Check [`record_mac`]. A wrong epoch key is rejected.
pub fn verify_record_mac(epoch_key: &[u8], canonical: &[u8], mac: &[u8]) -> Result<(), Error> {
    with_cached_epoch(epoch_key, |epoch| epoch.verify(canonical, mac))?
}

/// Bytes a Commit signature must cover. Same layout as SeekStorm's oplog hook.
pub fn commit_signed_bytes(generation_hash: &[u8], seq_lo: u64, seq_hi: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10 + generation_hash.len() + 16);
    payload.extend_from_slice(b"pq1-commit");
    payload.extend_from_slice(generation_hash);
    payload.extend_from_slice(&seq_lo.to_le_bytes());
    payload.extend_from_slice(&seq_hi.to_le_bytes());
    payload
}

/// Commit statement. The signatures cover the generation hash and the seq range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    /// Generation hash the signatures must cover.
    pub generation_hash: Vec<u8>,
    /// First seq covered by this commit.
    pub seq_lo: u64,
    /// Last seq covered by this commit.
    pub seq_hi: u64,
    /// ML-DSA-65 and Ed25519 over [`commit_signed_bytes`].
    pub signature: DualSignature,
}

/// Sign a commit with both algorithms.
pub fn sign_commit(
    secret: &HybridSecret,
    generation_hash: &[u8],
    seq_lo: u64,
    seq_hi: u64,
) -> Commit {
    let message = commit_signed_bytes(generation_hash, seq_lo, seq_hi);
    Commit {
        generation_hash: generation_hash.to_vec(),
        seq_lo,
        seq_hi,
        signature: secret.sign(&message),
    }
}

/// Reject a commit whose signatures do not cover `generation_hash` and the seq range.
pub fn verify_commit(public: &HybridPublic, commit: &Commit) -> Result<(), Error> {
    let message = commit_signed_bytes(&commit.generation_hash, commit.seq_lo, commit.seq_hi);
    verify_dual(public, &message, &commit.signature).map_err(|_| Error::CommitRejected)
}

/// SHAKE256-256 of generation bytes. SeekStorm installs this as `OplogHooks::hash_generation`.
pub fn hash_generation(bytes: &[u8]) -> [u8; 32] {
    shake256(&[bytes])
}

/// HMAC callback matching `OplogHooks::mac`.
pub fn mac_hook(epoch_key: &[u8], canonical: &[u8]) -> Vec<u8> {
    record_mac(epoch_key, canonical)
        .map(|mac| mac.to_vec())
        .unwrap_or_default()
}

/// HMAC callback matching `OplogHooks::verify_mac`.
pub fn verify_mac_hook(epoch_key: &[u8], canonical: &[u8], mac: &[u8]) -> bool {
    verify_record_mac(epoch_key, canonical, mac).is_ok()
}

/// Dual signature callback matching `OplogHooks::sign_commit`.
pub fn sign_commit_hook(secret: &HybridSecret, payload: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let signature = secret.sign(payload);
    (signature.mldsa, signature.ed25519)
}

/// Dual verify callback matching `OplogHooks::verify_commit`.
///
/// A missing half is a failure. Both signatures have to verify.
pub fn verify_commit_hook(
    public: &HybridPublic,
    payload: &[u8],
    mldsa: &[u8],
    ed25519: &[u8],
) -> bool {
    verify_dual(
        public,
        payload,
        &DualSignature {
            mldsa: mldsa.to_vec(),
            ed25519: ed25519.to_vec(),
        },
    )
    .is_ok()
}

fn gcm_nonce(bytes: &[u8]) -> &Nonce<U12> {
    <&Nonce<U12>>::try_from(bytes).expect("12-byte nonce")
}

fn seal_aes(
    key: &[u8; 32],
    nonce: &[u8; 12],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<Vec<u8>, Error> {
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| Error::KeyRejected)?;
    let nonce = gcm_nonce(nonce);
    cipher
        .encrypt(
            nonce,
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| Error::DecryptFailed)
}

fn open_aes(
    key: &[u8; 32],
    nonce: &[u8; 12],
    aad: &[u8],
    ciphertext: &[u8],
) -> Result<Vec<u8>, Error> {
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| Error::KeyRejected)?;
    let nonce = gcm_nonce(nonce);
    cipher
        .decrypt(
            nonce,
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| Error::DecryptFailed)
}

fn seal_prefixed(key: &[u8; 32], aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, Error> {
    let nonce = os_random::<12>();
    let ciphertext = seal_aes(key, &nonce, aad, plaintext)?;
    let mut out = Vec::with_capacity(12 + ciphertext.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

fn open_prefixed(key: &[u8; 32], aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>, Error> {
    if sealed.len() < 12 {
        return Err(Error::DecryptFailed);
    }
    let mut nonce = [0u8; 12];
    nonce.copy_from_slice(&sealed[..12]);
    open_aes(key, &nonce, aad, &sealed[12..])
}

/// Common transport key. Announcements are AES-256-GCM under this key.
#[derive(Clone, Zeroize)]
pub struct TransportKey([u8; 32]);

impl Drop for TransportKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl std::fmt::Debug for TransportKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TransportKey([redacted])")
    }
}

/// Announcement ciphertext plus the node dual signature over that ciphertext.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Announcement {
    /// AES-256-GCM nonce and ciphertext.
    pub ciphertext: Vec<u8>,
    /// ML-DSA-65 and Ed25519 over `ciphertext`.
    pub signature: DualSignature,
}

impl TransportKey {
    /// Draw a 256-bit transport key from the operating system CSPRNG.
    pub fn generate() -> Self {
        Self(os_random())
    }

    /// Rebuild a transport key.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Borrow the key bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Encrypt with AES-256-GCM. The nonce is the first 12 bytes.
    pub fn seal(&self, plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        seal_prefixed(&self.0, ANNOUNCE_AAD, plaintext)
    }

    /// Decrypt a blob from [`Self::seal`].
    pub fn open(&self, ciphertext: &[u8]) -> Result<Vec<u8>, Error> {
        open_prefixed(&self.0, ANNOUNCE_AAD, ciphertext)
    }

    /// Encrypt an announcement and sign the ciphertext with both algorithms.
    pub fn seal_announcement(
        &self,
        signer: &HybridSecret,
        plaintext: &[u8],
    ) -> Result<Announcement, Error> {
        let ciphertext = self.seal(plaintext)?;
        Ok(Announcement {
            signature: signer.sign(&ciphertext),
            ciphertext,
        })
    }

    /// Require both signatures, then open the AES-256-GCM ciphertext.
    pub fn open_announcement(
        &self,
        signer: &HybridPublic,
        announcement: &Announcement,
    ) -> Result<Vec<u8>, Error> {
        verify_dual(signer, &announcement.ciphertext, &announcement.signature)?;
        self.open(&announcement.ciphertext)
    }
}

/// First flight of a `pq1` session. Both public halves are required.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hello {
    /// Offered suite. Absent and empty are not classical.
    pub suite: Option<String>,
    /// ML-KEM-768 encapsulation key. `None` means the handshake cannot derive a key.
    pub mlkem_encapsulation_key: Option<Vec<u8>>,
    /// Ephemeral X25519 public key.
    pub x25519_public: Option<[u8; 32]>,
}

/// Second flight. Carries the ML-KEM ciphertext and the responder X25519 public key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Accept {
    /// Suite the responder accepted. Only `pq1` is produced.
    pub suite: String,
    /// ML-KEM-768 ciphertext.
    pub mlkem_ciphertext: Vec<u8>,
    /// Ephemeral X25519 public key.
    pub x25519_public: [u8; 32],
}

/// AES-256 key produced by HKDF-SHA384 over both shared secrets.
///
/// The AES-256-GCM cipher is built on first use and reused. Sealing a later
/// oplog pull or search does not run the handshake again.
pub struct SessionKey {
    key: [u8; 32],
    aead: std::sync::OnceLock<Aes256Gcm>,
}

impl Clone for SessionKey {
    fn clone(&self) -> Self {
        Self::from_key_bytes(self.key)
    }
}

impl Drop for SessionKey {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

impl std::fmt::Debug for SessionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionKey([redacted])")
    }
}

impl SessionKey {
    fn from_key_bytes(key: [u8; 32]) -> Self {
        Self {
            key,
            aead: std::sync::OnceLock::new(),
        }
    }

    fn cipher(&self) -> &Aes256Gcm {
        self.aead
            .get_or_init(|| Aes256Gcm::new_from_slice(&self.key).expect("session key is 32 bytes"))
    }

    /// Borrow the AES-256 key.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.key
    }

    /// Encrypt under this session. A later session's key does not open the result.
    ///
    /// This reuses the cipher from the handshake. It does not encapsulate again.
    pub fn seal(&self, plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        let nonce = os_random::<12>();
        seal_with(self.cipher(), &nonce, SESSION_AAD, plaintext)
    }

    /// Decrypt a blob from [`Self::seal`].
    pub fn open(&self, ciphertext: &[u8]) -> Result<Vec<u8>, Error> {
        open_with(self.cipher(), SESSION_AAD, ciphertext)
    }

    /// Open session for many records. `direction` is 0 or 1 so each side has its own nonces.
    pub fn session(&self, direction: u8) -> Session {
        Session::from_key(self, direction)
    }
}

/// One open `pq1` session.
///
/// Build it from a [`SessionKey`] after a single handshake. [`Self::seal`] and
/// [`Self::open`] reuse that AES-256-GCM key for every oplog pull and search.
pub struct Session {
    aead: Aes256Gcm,
    direction: u8,
    sent: std::sync::atomic::AtomicU64,
}

impl Session {
    /// Bind `key` into a cipher once. This is not a handshake.
    pub fn from_key(key: &SessionKey, direction: u8) -> Self {
        let aead = Aes256Gcm::new_from_slice(key.as_bytes()).expect("session key is 32 bytes");
        Self {
            aead,
            direction,
            sent: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Messages sealed by this session since it was opened.
    pub fn sealed_messages(&self) -> u64 {
        self.sent.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Encrypt one message under the session key established at handshake.
    pub fn seal(&self, plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        let counter = self.sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut nonce = [0u8; 12];
        nonce[0] = self.direction;
        nonce[4..].copy_from_slice(&counter.to_be_bytes());
        seal_with(&self.aead, &nonce, SESSION_AAD, plaintext)
    }

    /// Decrypt a message sealed by the peer's session for this same key.
    pub fn open(&self, sealed: &[u8]) -> Result<Vec<u8>, Error> {
        open_with(&self.aead, SESSION_AAD, sealed)
    }
}

fn seal_with(
    cipher: &Aes256Gcm,
    nonce: &[u8; 12],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<Vec<u8>, Error> {
    let ciphertext = cipher
        .encrypt(
            gcm_nonce(nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| Error::DecryptFailed)?;
    let mut out = Vec::with_capacity(12 + ciphertext.len());
    out.extend_from_slice(nonce);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

fn open_with(cipher: &Aes256Gcm, aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>, Error> {
    if sealed.len() < 12 {
        return Err(Error::DecryptFailed);
    }
    cipher
        .decrypt(
            gcm_nonce(&sealed[..12]),
            Payload {
                msg: &sealed[12..],
                aad,
            },
        )
        .map_err(|_| Error::DecryptFailed)
}

/// HKDF-SHA384 over the ML-KEM-768 shared secret and the X25519 shared secret.
///
/// If either share is missing, this returns [`Error::HandshakeIncomplete`] and
/// does not produce a [`SessionKey`].
pub fn derive_session_key(
    mlkem_shared: Option<&[u8]>,
    x25519_shared: Option<&[u8]>,
) -> Result<SessionKey, Error> {
    let Some(kem) = mlkem_shared.filter(|share| share.len() == 32) else {
        return Err(Error::HandshakeIncomplete);
    };
    let Some(x25519) = x25519_shared.filter(|share| share.len() == 32) else {
        return Err(Error::HandshakeIncomplete);
    };
    let mut ikm = [0u8; 64];
    ikm[..32].copy_from_slice(kem);
    ikm[32..].copy_from_slice(x25519);
    let hk = Hkdf::<Sha384>::new(Some(SESSION_SALT), &ikm);
    let mut okm = [0u8; 32];
    let expanded = hk.expand(SESSION_INFO, &mut okm);
    ikm.zeroize();
    expanded.map_err(|_| Error::HandshakeIncomplete)?;
    let session = SessionKey::from_key_bytes(okm);
    okm.zeroize();
    Ok(session)
}

/// Initiator ephemeral secrets. They are dropped after [`Self::finish`].
pub struct Initiator {
    dk: ml_kem::DecapsulationKey<MlKem768>,
    x25519: EphemeralSecret,
}

impl Initiator {
    /// Start a `pq1` handshake with a fresh ML-KEM-768 key and a fresh X25519 key.
    pub fn start() -> (Self, Hello) {
        let (dk, ek) = MlKem768::generate_keypair();
        let x25519 = EphemeralSecret::random();
        let public = X25519Public::from(&x25519);
        let hello = Hello {
            suite: Some(SUITE.to_string()),
            mlkem_encapsulation_key: Some(KemExport::to_bytes(&ek).as_slice().to_vec()),
            x25519_public: Some(public.to_bytes()),
        };
        (Self { dk, x25519 }, hello)
    }

    /// Classical-only hello: X25519 and no ML-KEM-768 encapsulation key.
    pub fn start_without_mlkem() -> (Self, Hello) {
        let (initiator, mut hello) = Self::start();
        hello.suite = Some("classical".to_string());
        hello.mlkem_encapsulation_key = None;
        (initiator, hello)
    }

    /// Finish the handshake. A missing ML-KEM ciphertext does not derive a key.
    pub fn finish(self, accept: &Accept) -> Result<SessionKey, Error> {
        accept_suite(Some(accept.suite.as_str()))?;
        if accept.mlkem_ciphertext.is_empty() {
            return Err(Error::HandshakeIncomplete);
        }
        let kem = self
            .dk
            .decapsulate_slice(&accept.mlkem_ciphertext)
            .map_err(|_| Error::HandshakeIncomplete)?;
        let x25519 = self
            .x25519
            .diffie_hellman(&X25519Public::from(accept.x25519_public));
        derive_session_key(Some(kem.as_slice()), Some(x25519.as_bytes()))
    }
}

/// Responder that completes a `pq1` handshake or refuses to derive a key.
pub struct Responder;

impl Responder {
    /// Accept `hello`.
    ///
    /// Missing suite, an empty suite, a classical-only suite, or a hello
    /// without ML-KEM-768 returns an error and does not derive a session key.
    pub fn accept(hello: &Hello) -> Result<(SessionKey, Accept), Error> {
        accept_suite(hello.suite.as_deref())?;
        let Some(ek_bytes) = hello
            .mlkem_encapsulation_key
            .as_ref()
            .filter(|bytes| !bytes.is_empty())
        else {
            return Err(Error::HandshakeIncomplete);
        };
        let Some(x25519_public) = hello.x25519_public else {
            return Err(Error::HandshakeIncomplete);
        };
        let encoded = KemKey::<EncapsulationKey<MlKem768>>::try_from(ek_bytes.as_slice())
            .map_err(|_| Error::HandshakeIncomplete)?;
        let ek =
            EncapsulationKey::<MlKem768>::new(&encoded).map_err(|_| Error::HandshakeIncomplete)?;
        let (ciphertext, kem_shared) = ek.encapsulate();
        let x25519 = EphemeralSecret::random();
        let x25519_out = X25519Public::from(&x25519);
        let x25519_shared = x25519.diffie_hellman(&X25519Public::from(x25519_public));
        let key = derive_session_key(Some(kem_shared.as_slice()), Some(x25519_shared.as_bytes()))?;
        Ok((
            key,
            Accept {
                suite: SUITE.to_string(),
                mlkem_ciphertext: ciphertext.as_slice().to_vec(),
                x25519_public: x25519_out.to_bytes(),
            },
        ))
    }
}

/// What a node stores: its hybrid secret, the transport key, and a root signature.
#[derive(Clone, Debug)]
pub struct NodeEnvelope {
    /// Node ML-DSA-65 and Ed25519 secret. This is not the root secret.
    pub secret: HybridSecret,
    /// Common transport key.
    pub transport: TransportKey,
    /// Certificate bytes signed by the root.
    pub certificate: Vec<u8>,
    /// Root dual signature over `certificate`.
    pub signature: DualSignature,
}

/// [`NodeEnvelope`] sealed with AES-256-GCM under the operator seed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedEnvelope {
    /// AES-256-GCM nonce and ciphertext.
    pub bytes: Vec<u8>,
}

impl NodeEnvelope {
    /// Build an envelope and sign `certificate` with the root.
    pub fn new(
        root: &Root,
        secret: HybridSecret,
        transport: TransportKey,
        certificate: Vec<u8>,
    ) -> Self {
        let signature = root.sign(&certificate);
        Self {
            secret,
            transport,
            certificate,
            signature,
        }
    }

    /// Seal under the operator seed. The passphrase wrapping key is not used.
    pub fn seal(&self, seed: &OperatorSeed) -> Result<SealedEnvelope, Error> {
        Ok(SealedEnvelope {
            bytes: seal_prefixed(seed.as_bytes(), NODE_AAD, &self.encode())?,
        })
    }

    /// Open an envelope sealed by [`Self::seal`].
    pub fn open(sealed: &SealedEnvelope, seed: &OperatorSeed) -> Result<Self, Error> {
        let plaintext = open_prefixed(seed.as_bytes(), NODE_AAD, &sealed.bytes)?;
        Self::decode(&plaintext)
    }

    fn encode(&self) -> Vec<u8> {
        let secret = self.secret.to_bytes();
        let mut out = Vec::new();
        out.extend_from_slice(b"PQ1E1");
        out.extend_from_slice(&secret);
        out.extend_from_slice(self.transport.as_bytes());
        push_bytes(&mut out, &self.certificate);
        push_bytes(&mut out, &self.signature.mldsa);
        push_bytes(&mut out, &self.signature.ed25519);
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let rest = bytes
            .strip_prefix(b"PQ1E1")
            .ok_or(Error::EnvelopeRejected)?;
        if rest.len() < 64 + 32 {
            return Err(Error::EnvelopeRejected);
        }
        let mut secret_bytes = [0u8; 64];
        secret_bytes.copy_from_slice(&rest[..64]);
        let secret = HybridSecret::from_bytes(&secret_bytes)?;
        secret_bytes.zeroize();
        let mut transport = [0u8; 32];
        transport.copy_from_slice(&rest[64..96]);
        let (certificate, rest) = pop_bytes(&rest[96..])?;
        let (mldsa, rest) = pop_bytes(rest)?;
        let (ed25519, rest) = pop_bytes(rest)?;
        if !rest.is_empty() {
            return Err(Error::EnvelopeRejected);
        }
        Ok(Self {
            secret,
            transport: TransportKey::from_bytes(transport),
            certificate,
            signature: DualSignature { mldsa, ed25519 },
        })
    }
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("length fits u32");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
}

fn pop_bytes(bytes: &[u8]) -> Result<(Vec<u8>, &[u8]), Error> {
    if bytes.len() < 4 {
        return Err(Error::EnvelopeRejected);
    }
    let len = usize::try_from(u32::from_le_bytes(
        bytes[..4].try_into().map_err(|_| Error::EnvelopeRejected)?,
    ))
    .map_err(|_| Error::EnvelopeRejected)?;
    let rest = &bytes[4..];
    if rest.len() < len {
        return Err(Error::EnvelopeRejected);
    }
    Ok((rest[..len].to_vec(), &rest[len..]))
}
