//! Hybrid primitives for announcements and the pq1 session.
//!
//! AES-256-GCM carries announcements and session frames. The session key is HKDF-SHA384
//! over the ML-KEM-768 shared secret concatenated with the X25519 shared secret.
//! Announcements are signed with both ML-DSA-65 and Ed25519.

use aes_gcm::aead::consts::U12;
use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, KeyInit, Nonce};
use ed25519_dalek::{
    Signature as EdSignature, Signer as EdSigner, SigningKey, Verifier, VerifyingKey,
};
use hkdf::Hkdf;
use ml_dsa::{
    EncodedVerifyingKey, Generate, KeyExport, KeyInit as MlKeyInit, Keypair, MlDsa65, Signature,
    SignatureEncoding, Signer as MlSigner, SigningKey as MlSigningKey, Verifier as MlVerifier,
    VerifyingKey as MlVerifyingKey,
};
use ml_kem::array::Array;
use ml_kem::ml_kem_768::Ciphertext as MlKemCiphertext;
use ml_kem::{
    Decapsulate, DecapsulationKey, Encapsulate, EncapsulationKey, Kem, KeySizeUser, MlKem768,
};
use rand::rand_core::UnwrapErr;
use rand::rngs::SysRng;
use sha2::Sha384;
use shake::Shake256;
use shake::{ExtendableOutput, Update, XofReader};
use x25519_dalek::{EphemeralSecret, PublicKey};

use crate::error::NetError;

pub struct MlDsaIdentity {
    key: MlSigningKey<MlDsa65>,
}

impl MlDsaIdentity {
    pub fn generate() -> Self {
        Self {
            key: MlSigningKey::<MlDsa65>::generate(),
        }
    }

    pub fn public_bytes(&self) -> Vec<u8> {
        self.key.verifying_key().to_bytes().as_slice().to_vec()
    }

    pub fn sign(&self, message: &[u8]) -> Vec<u8> {
        self.key.sign(message).to_vec()
    }
}

pub fn mldsa_verify(public: &[u8], message: &[u8], signature: &[u8]) -> bool {
    let Ok(encoded) = EncodedVerifyingKey::<MlDsa65>::try_from(public) else {
        return false;
    };
    let verifying = MlVerifyingKey::<MlDsa65>::new(&encoded);
    let Ok(signature) = Signature::<MlDsa65>::try_from(signature) else {
        return false;
    };
    verifying.verify(message, &signature).is_ok()
}

pub struct EdIdentity {
    key: SigningKey,
}

impl EdIdentity {
    pub fn generate() -> Self {
        Self {
            key: SigningKey::generate(&mut UnwrapErr(SysRng)),
        }
    }

    pub fn public_bytes(&self) -> [u8; 32] {
        self.key.verifying_key().to_bytes()
    }

    pub fn sign(&self, message: &[u8]) -> [u8; 64] {
        self.key.sign(message).to_bytes()
    }
}

pub fn ed25519_verify(public: &[u8; 32], message: &[u8], signature: &[u8; 64]) -> bool {
    let Ok(verifying) = VerifyingKey::from_bytes(public) else {
        return false;
    };
    let Ok(signature) = EdSignature::from_slice(signature) else {
        return false;
    };
    verifying.verify(message, &signature).is_ok()
}

pub struct X25519Ephemeral {
    secret: EphemeralSecret,
    public: [u8; 32],
}

impl X25519Ephemeral {
    pub fn generate() -> Self {
        let secret = EphemeralSecret::random_from_rng(&mut UnwrapErr(SysRng));
        let public = *PublicKey::from(&secret).as_bytes();
        Self { secret, public }
    }

    pub fn public_bytes(&self) -> [u8; 32] {
        self.public
    }

    pub fn diffie_hellman(self, peer: &[u8; 32]) -> [u8; 32] {
        let shared = self.secret.diffie_hellman(&PublicKey::from(*peer));
        *shared.as_bytes()
    }
}

pub struct MlKemDecapsulation {
    key: DecapsulationKey<MlKem768>,
}

impl MlKemDecapsulation {
    pub fn generate() -> (Self, Vec<u8>) {
        let (key, encapsulation) = MlKem768::generate_keypair();
        let bytes = encapsulation.to_bytes().as_slice().to_vec();
        (Self { key }, bytes)
    }

    pub fn decapsulate(&self, ciphertext: &[u8]) -> Result<Vec<u8>, NetError> {
        let ciphertext = MlKemCiphertext::try_from(ciphertext).map_err(|_| NetError::Crypto)?;
        Ok(self.key.decapsulate(&ciphertext).as_slice().to_vec())
    }
}

pub fn mlkem_encapsulate(encapsulation_key: &[u8]) -> Result<(Vec<u8>, Vec<u8>), NetError> {
    let encoded = Array::<u8, <EncapsulationKey<MlKem768> as KeySizeUser>::KeySize>::try_from(
        encapsulation_key,
    )
    .map_err(|_| NetError::Crypto)?;
    let key = EncapsulationKey::<MlKem768>::new(&encoded).map_err(|_| NetError::Crypto)?;
    let (ciphertext, shared) = key.encapsulate();
    Ok((ciphertext.as_slice().to_vec(), shared.as_slice().to_vec()))
}

pub fn shake256(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Shake256::default();
    for part in parts {
        hasher.update(part);
    }
    let mut out = [0u8; 32];
    hasher.finalize_xof().read(&mut out);
    out
}

pub fn hkdf_sha384(ikm: &[u8], salt: &[u8], info: &[u8], out: &mut [u8]) -> Result<(), NetError> {
    let hk = Hkdf::<Sha384>::new(Some(salt), ikm);
    hk.expand(info, out).map_err(|_| NetError::Crypto)
}

pub fn transport_key(seed: &[u8; 32]) -> [u8; 32] {
    let mut out = [0u8; 32];
    hkdf_sha384(seed, b"pq1-transport-salt", b"pq1-transport", &mut out).expect("hkdf length");
    out
}

pub fn session_keys(mlkem: &[u8], x25519: &[u8], transcript: &[u8]) -> ([u8; 32], [u8; 32]) {
    let mut ikm = Vec::with_capacity(mlkem.len() + x25519.len());
    ikm.extend_from_slice(mlkem);
    ikm.extend_from_slice(x25519);
    let mut out = [0u8; 64];
    hkdf_sha384(&ikm, transcript, b"pq1-session", &mut out).expect("hkdf length");
    let mut client_to_server = [0u8; 32];
    let mut server_to_client = [0u8; 32];
    client_to_server.copy_from_slice(&out[..32]);
    server_to_client.copy_from_slice(&out[32..]);
    (client_to_server, server_to_client)
}

/// AES-256-GCM key schedule, built once per session direction.
///
/// Search frames reuse this. Announcements still call [`aes_seal`], which builds
/// a schedule for that one envelope.
pub struct FrameCipher {
    cipher: Aes256Gcm,
}

impl FrameCipher {
    /// Expand a 32-byte session key. The length is fixed by HKDF, so this does not fail.
    pub fn new(key: &[u8; 32]) -> Self {
        Self {
            cipher: Aes256Gcm::new_from_slice(key).expect("aes-256 key is 32 bytes"),
        }
    }

    /// Encrypt one frame under the already expanded key.
    pub fn seal(
        &self,
        nonce: &[u8; 12],
        plaintext: &[u8],
        aad: &[u8],
    ) -> Result<Vec<u8>, NetError> {
        self.cipher
            .encrypt(
                gcm_nonce(nonce),
                Payload {
                    msg: plaintext,
                    aad,
                },
            )
            .map_err(|_| NetError::Crypto)
    }

    /// Decrypt one frame under the already expanded key.
    pub fn open(
        &self,
        nonce: &[u8; 12],
        ciphertext: &[u8],
        aad: &[u8],
    ) -> Result<Vec<u8>, NetError> {
        self.cipher
            .decrypt(
                gcm_nonce(nonce),
                Payload {
                    msg: ciphertext,
                    aad,
                },
            )
            .map_err(|_| NetError::Crypto)
    }
}

pub fn aes_seal(
    key: &[u8; 32],
    nonce: &[u8; 12],
    plaintext: &[u8],
    aad: &[u8],
) -> Result<Vec<u8>, NetError> {
    FrameCipher::new(key).seal(nonce, plaintext, aad)
}

pub fn aes_open(
    key: &[u8; 32],
    nonce: &[u8; 12],
    ciphertext: &[u8],
    aad: &[u8],
) -> Result<Vec<u8>, NetError> {
    FrameCipher::new(key).open(nonce, ciphertext, aad)
}

fn gcm_nonce(bytes: &[u8; 12]) -> &Nonce<U12> {
    <&Nonce<U12>>::try_from(bytes.as_slice()).expect("12-byte nonce")
}

pub fn frame_nonce(counter: u64) -> [u8; 12] {
    let mut nonce = [0u8; 12];
    nonce[4..].copy_from_slice(&counter.to_le_bytes());
    nonce
}
