//! pq1 session over a byte stream.
//!
//! The handshake completes ML-KEM-768 and X25519, then HKDF-SHA384, then AES-256-GCM.
//! If the ML-KEM ciphertext is missing the status byte is a refusal and no session key
//! is derived. The acceptor answers pulls and searches; it does not keep a listener list.

use std::collections::HashMap;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use seekstorm::remote_fanout::{
    FanoutMerge, FanoutPlan, FanoutSource, RemoteShardResult, RisingThreshold, ShardCandidate,
    ShardSearchRequest, cannot_beat, execute_fanout, stopped_shard,
};

use crate::crypto::{self, MlKemDecapsulation, X25519Ephemeral};
use crate::discovery::{Envelope, MembershipCache, NodeIdentity};
use crate::error::NetError;

/// Inputs for one [`SessionPool::search_fanout`]. Closures stay outside this struct.
pub struct FanoutArgs<'a> {
    /// Membership cache that names the active node for a shard.
    pub membership: &'a MembershipCache,
    /// Index name.
    pub index: &'a str,
    /// Unix time used to drop expired announcements.
    pub now: u64,
    /// Local and remote shard candidates.
    pub candidates: &'a [ShardCandidate],
    /// Planner output. Non-local active shards use a cached session.
    pub plan: &'a FanoutPlan,
    /// Query sent to each selected shard.
    pub request: ShardSearchRequest,
    /// Top-k kept after the merge.
    pub k: usize,
    /// Shard count used by the merge.
    pub shard_number: u64,
}

/// One oplog record after a seq.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OplogFrame {
    /// Seq of the record.
    pub seq: u64,
    /// Record bytes. The active does not need to know who pulls them.
    pub body: Vec<u8>,
}

/// Request inside an open session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op")]
pub enum ClientRequest {
    /// Records with seq strictly greater than `after`.
    OplogPull {
        /// Shard the pull is for.
        shard: u32,
        /// Exclusive lower bound.
        after: u64,
    },
    /// Search one shard. The body has no postings.
    ShardSearch {
        /// Query, threshold, and whether uncommitted docs are included.
        request: ShardSearchRequest,
    },
}

/// Reply inside an open session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op")]
pub enum ServerReply {
    /// Oplog tail.
    Oplog {
        /// Records after the requested seq.
        records: Vec<OplogFrame>,
    },
    /// Shard search result. Top-k, df, length, facets, and seq.
    Search {
        /// Stats and hits. Postings are not included.
        result: RemoteShardResult,
    },
}

/// Future returned by a session handler.
pub type ReplyFut = Pin<Box<dyn Future<Output = ServerReply> + Send>>;

/// Open session. Application bytes are AES-256-GCM under the hybrid key.
pub struct Pq1Session<S> {
    stream: S,
    /// Expanded once at handshake. Search frames do not schedule the key again.
    send: crypto::FrameCipher,
    recv: crypto::FrameCipher,
    send_counter: u64,
    recv_counter: u64,
    /// Peer authenticated by both handshake signatures. Not a socket address.
    peer_id: [u8; 32],
}

impl<S> Pq1Session<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    /// Pull oplog records with seq greater than `after`.
    pub async fn pull_oplog(
        &mut self,
        shard: u32,
        after: u64,
    ) -> Result<Vec<OplogFrame>, NetError> {
        self.send(&ClientRequest::OplogPull { shard, after })
            .await?;
        match self.recv().await? {
            ServerReply::Oplog { records } => Ok(records),
            ServerReply::Search { .. } => Err(NetError::Protocol("expected oplog")),
        }
    }

    /// Search the shard at the other end of the session.
    pub async fn shard_search(
        &mut self,
        request: ShardSearchRequest,
    ) -> Result<RemoteShardResult, NetError> {
        self.send(&ClientRequest::ShardSearch { request }).await?;
        match self.recv().await? {
            ServerReply::Search { result } => Ok(result),
            ServerReply::Oplog { .. } => Err(NetError::Protocol("expected search")),
        }
    }

    /// Close the write half so the peer's read returns.
    pub async fn shutdown(&mut self) -> Result<(), NetError> {
        self.stream.shutdown().await?;
        Ok(())
    }

    async fn send(&mut self, request: &ClientRequest) -> Result<(), NetError> {
        let plaintext = serde_json::to_vec(request).map_err(|_| NetError::Protocol("request"))?;
        write_secret(
            &mut self.stream,
            &self.send,
            &mut self.send_counter,
            &plaintext,
        )
        .await
    }

    async fn recv(&mut self) -> Result<ServerReply, NetError> {
        let plaintext = read_secret(&mut self.stream, &self.recv, &mut self.recv_counter).await?;
        serde_json::from_slice(&plaintext).map_err(|_| NetError::Protocol("reply"))
    }
}

/// Client half of the handshake.
///
/// `send_mlkem` must be true. Without the ML-KEM ciphertext the server refuses and
/// this function returns [`NetError::ChannelClosed`] without a session.
pub async fn open_client<S>(
    mut stream: S,
    identity: &NodeIdentity,
    send_mlkem: bool,
) -> Result<Pq1Session<S>, NetError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let server_hello = read_hello(&mut stream).await?;
    if server_hello.mlkem.is_empty() {
        return Err(NetError::ChannelClosed);
    }
    let server_message = hello_message(&server_hello.x25519, &server_hello.mlkem);
    if !verify_hello(
        &server_hello.ed25519_vk,
        &server_hello.ed25519_sig,
        &server_hello.mldsa_vk,
        &server_hello.mldsa_sig,
        &server_message,
    ) {
        return Err(NetError::ChannelClosed);
    }

    let x25519 = X25519Ephemeral::generate();
    let (mlkem_ct, mlkem_ss) = if send_mlkem {
        let (ct, ss) = crypto::mlkem_encapsulate(&server_hello.mlkem)?;
        (ct, Some(ss))
    } else {
        (Vec::new(), None)
    };
    let client_hello = sign_hello(identity, x25519.public_bytes(), mlkem_ct);
    write_hello(&mut stream, &client_hello).await?;

    let mut status = [0u8; 1];
    stream.read_exact(&mut status).await?;
    let Some(mlkem_ss) = mlkem_ss else {
        return Err(NetError::ChannelClosed);
    };
    if status[0] != 1 {
        return Err(NetError::ChannelClosed);
    }

    let x25519_ss = x25519.diffie_hellman(&server_hello.x25519);
    let transcript = transcript_bytes(
        &server_hello.x25519,
        &client_hello.x25519,
        &server_hello.mlkem,
        &client_hello.mlkem,
    );
    let (send_key, recv_key) = crypto::session_keys(&mlkem_ss, &x25519_ss, &transcript);
    Ok(Pq1Session {
        stream,
        send: crypto::FrameCipher::new(&send_key),
        recv: crypto::FrameCipher::new(&recv_key),
        send_counter: 0,
        recv_counter: 0,
        peer_id: authenticated_peer_id(&server_hello.ed25519_vk, &server_hello.mldsa_vk),
    })
}

/// Accept one connection and answer requests until the peer closes.
///
/// The handler is the local shard. Callers do not register listeners.
pub async fn serve<S, F>(
    mut stream: S,
    identity: &NodeIdentity,
    mut handler: F,
) -> Result<(), NetError>
where
    S: AsyncRead + AsyncWrite + Unpin,
    F: FnMut(ClientRequest) -> ReplyFut + Send,
{
    let session = match accept_handshake(&mut stream, identity).await {
        Ok(keys) => keys,
        Err(err) => {
            let _ = stream.write_all(&[0u8]).await;
            let _ = stream.flush().await;
            return Err(err);
        }
    };
    let mut session = Pq1Session {
        stream,
        send: crypto::FrameCipher::new(&session.1),
        recv: crypto::FrameCipher::new(&session.0),
        send_counter: 0,
        recv_counter: 0,
        peer_id: session.2,
    };
    // The server sends with the server-to-client key and receives the client-to-server key.
    // `accept_handshake` returns (client_to_server, server_to_client).
    loop {
        let request = match session.recv_request().await {
            Ok(request) => request,
            Err(NetError::Io(err)) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        let reply = handler(request).await;
        session.send_reply(&reply).await?;
    }
}

impl<S> Pq1Session<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    async fn recv_request(&mut self) -> Result<ClientRequest, NetError> {
        let plaintext = read_secret(&mut self.stream, &self.recv, &mut self.recv_counter).await?;
        serde_json::from_slice(&plaintext).map_err(|_| NetError::Protocol("request"))
    }

    async fn send_reply(&mut self, reply: &ServerReply) -> Result<(), NetError> {
        let plaintext = serde_json::to_vec(reply).map_err(|_| NetError::Protocol("reply"))?;
        write_secret(
            &mut self.stream,
            &self.send,
            &mut self.send_counter,
            &plaintext,
        )
        .await
    }
}

async fn accept_handshake<S>(
    stream: &mut S,
    identity: &NodeIdentity,
) -> Result<([u8; 32], [u8; 32], [u8; 32]), NetError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let x25519 = X25519Ephemeral::generate();
    let (mlkem, ek) = MlKemDecapsulation::generate();
    let server_hello = sign_hello(identity, x25519.public_bytes(), ek);
    write_hello(stream, &server_hello).await?;
    let client_hello = read_hello(stream).await?;
    if client_hello.mlkem.is_empty() {
        return Err(NetError::ChannelClosed);
    }
    let client_message = hello_message(&client_hello.x25519, &client_hello.mlkem);
    if !verify_hello(
        &client_hello.ed25519_vk,
        &client_hello.ed25519_sig,
        &client_hello.mldsa_vk,
        &client_hello.mldsa_sig,
        &client_message,
    ) {
        return Err(NetError::ChannelClosed);
    }
    let mlkem_ss = mlkem.decapsulate(&client_hello.mlkem)?;
    stream.write_all(&[1u8]).await?;
    stream.flush().await?;
    let x25519_ss = x25519.diffie_hellman(&client_hello.x25519);
    let transcript = transcript_bytes(
        &server_hello.x25519,
        &client_hello.x25519,
        &server_hello.mlkem,
        &client_hello.mlkem,
    );
    let (client_to_server, server_to_client) =
        crypto::session_keys(&mlkem_ss, &x25519_ss, &transcript);
    let peer_id = authenticated_peer_id(&client_hello.ed25519_vk, &client_hello.mldsa_vk);
    Ok((client_to_server, server_to_client, peer_id))
}

/// Id of the peer that signed the handshake with Ed25519 and ML-DSA-65.
pub fn authenticated_peer_id(ed25519_vk: &[u8; 32], mldsa_vk: &[u8]) -> [u8; 32] {
    crypto::shake256(&[ed25519_vk.as_slice(), mldsa_vk])
}

/// Open sessions keyed by the authenticated peer, not by a socket address.
///
/// A session remembered for one peer is not returned for another.
#[derive(Clone, Debug, Default)]
pub struct SessionTable {
    by_peer: std::collections::BTreeMap<[u8; 32], [u8; 32]>,
}

impl SessionTable {
    /// Remember a session whose handshake completed ML-KEM-768 and X25519.
    pub fn remember(&mut self, peer_id: [u8; 32]) {
        self.by_peer.insert(peer_id, peer_id);
    }

    /// The session for this peer, if one is open.
    pub fn reuse(&self, peer_id: &[u8; 32]) -> Option<[u8; 32]> {
        self.by_peer.get(peer_id).copied()
    }
}

impl<S> Pq1Session<S> {
    /// Peer authenticated on this session. Reuse looks this id up, not the address.
    pub fn peer_id(&self) -> [u8; 32] {
        self.peer_id
    }

    /// Record this session under its authenticated peer.
    pub fn remember_in(&self, table: &mut SessionTable) {
        table.remember(self.peer_id);
    }
}

fn transcript_bytes(
    server_x25519: &[u8; 32],
    client_x25519: &[u8; 32],
    ek: &[u8],
    ct: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + ek.len() + ct.len());
    out.extend_from_slice(server_x25519);
    out.extend_from_slice(client_x25519);
    out.extend_from_slice(ek);
    out.extend_from_slice(ct);
    out
}

struct Hello {
    x25519: [u8; 32],
    mlkem: Vec<u8>,
    ed25519_vk: [u8; 32],
    ed25519_sig: [u8; 64],
    mldsa_vk: Vec<u8>,
    mldsa_sig: Vec<u8>,
}

fn hello_message(x25519: &[u8; 32], mlkem: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(32 + mlkem.len());
    message.extend_from_slice(x25519);
    message.extend_from_slice(mlkem);
    message
}

fn sign_hello(identity: &NodeIdentity, x25519: [u8; 32], mlkem: Vec<u8>) -> Hello {
    let message = hello_message(&x25519, &mlkem);
    let (ed25519_sig, mldsa_sig) = identity.sign(&message);
    Hello {
        x25519,
        mlkem,
        ed25519_vk: identity.ed.public_bytes(),
        ed25519_sig,
        mldsa_vk: identity.ml.public_bytes(),
        mldsa_sig,
    }
}

fn verify_hello(
    ed_vk: &[u8; 32],
    ed_sig: &[u8; 64],
    ml_vk: &[u8],
    ml_sig: &[u8],
    message: &[u8],
) -> bool {
    crypto::ed25519_verify(ed_vk, message, ed_sig) && crypto::mldsa_verify(ml_vk, message, ml_sig)
}

fn encode_hello(hello: &Hello) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&hello.x25519);
    crate::discovery::write_u32(&mut out, hello.mlkem.len() as u32);
    out.extend_from_slice(&hello.mlkem);
    out.extend_from_slice(&hello.ed25519_vk);
    out.extend_from_slice(&hello.ed25519_sig);
    crate::discovery::write_u32(&mut out, hello.mldsa_vk.len() as u32);
    out.extend_from_slice(&hello.mldsa_vk);
    crate::discovery::write_u32(&mut out, hello.mldsa_sig.len() as u32);
    out.extend_from_slice(&hello.mldsa_sig);
    out
}

fn decode_hello(bytes: &[u8]) -> Result<Hello, NetError> {
    let mut input = bytes;
    let mut x25519 = [0u8; 32];
    x25519.copy_from_slice(crate::discovery::take(&mut input, 32)?);
    let mlkem_len = crate::discovery::read_u32(&mut input)? as usize;
    let mlkem = crate::discovery::take_vec(&mut input, mlkem_len)?;
    let mut ed25519_vk = [0u8; 32];
    ed25519_vk.copy_from_slice(crate::discovery::take(&mut input, 32)?);
    let mut ed25519_sig = [0u8; 64];
    ed25519_sig.copy_from_slice(crate::discovery::take(&mut input, 64)?);
    let mldsa_vk_len = crate::discovery::read_u32(&mut input)? as usize;
    let mldsa_vk = crate::discovery::take_vec(&mut input, mldsa_vk_len)?;
    let mldsa_sig_len = crate::discovery::read_u32(&mut input)? as usize;
    let mldsa_sig = crate::discovery::take_vec(&mut input, mldsa_sig_len)?;
    Ok(Hello {
        x25519,
        mlkem,
        ed25519_vk,
        ed25519_sig,
        mldsa_vk,
        mldsa_sig,
    })
}

async fn write_hello<S>(stream: &mut S, hello: &Hello) -> Result<(), NetError>
where
    S: AsyncWrite + Unpin,
{
    write_len(stream, &encode_hello(hello)).await
}

async fn read_hello<S>(stream: &mut S) -> Result<Hello, NetError>
where
    S: AsyncRead + Unpin,
{
    let bytes = read_len(stream).await?;
    decode_hello(&bytes)
}

async fn write_len<S>(stream: &mut S, bytes: &[u8]) -> Result<(), NetError>
where
    S: AsyncWrite + Unpin,
{
    let len = u32::try_from(bytes.len()).map_err(|_| NetError::Protocol("frame length"))?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(bytes).await?;
    stream.flush().await?;
    Ok(())
}

async fn read_len<S>(stream: &mut S) -> Result<Vec<u8>, NetError>
where
    S: AsyncRead + Unpin,
{
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > 1_048_576 {
        return Err(NetError::Protocol("frame too large"));
    }
    let mut bytes = vec![0u8; len];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

async fn write_secret<S>(
    stream: &mut S,
    cipher: &crypto::FrameCipher,
    counter: &mut u64,
    plaintext: &[u8],
) -> Result<(), NetError>
where
    S: AsyncWrite + Unpin,
{
    let nonce = crypto::frame_nonce(*counter);
    *counter += 1;
    let ciphertext = cipher.seal(&nonce, plaintext, b"pq1-frame")?;
    write_len(stream, &ciphertext).await
}

async fn read_secret<S>(
    stream: &mut S,
    cipher: &crypto::FrameCipher,
    counter: &mut u64,
) -> Result<Vec<u8>, NetError>
where
    S: AsyncRead + Unpin,
{
    let ciphertext = read_len(stream).await?;
    let nonce = crypto::frame_nonce(*counter);
    *counter += 1;
    cipher.open(&nonce, &ciphertext, b"pq1-frame")
}

/// Bind a TCP listener on 127.0.0.1 with an ephemeral port.
pub async fn listen_loopback() -> Result<(TcpListener, SocketAddr), NetError> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    ensure_loopback(addr)?;
    Ok((listener, addr))
}

/// Send one envelope to a loopback address.
pub async fn push_envelope(addr: SocketAddr, envelope: &Envelope) -> Result<(), NetError> {
    ensure_loopback(addr)?;
    let mut stream = TcpStream::connect(addr).await?;
    write_len(&mut stream, &envelope.to_bytes()).await?;
    stream.shutdown().await?;
    Ok(())
}

/// Accept one loopback connection and read one envelope.
pub async fn recv_envelope(listener: &TcpListener) -> Result<Envelope, NetError> {
    let (mut stream, peer) = listener.accept().await?;
    ensure_loopback(peer)?;
    let bytes = read_len(&mut stream).await?;
    Envelope::from_bytes(&bytes)
}

/// Open a pq1 session to a loopback address. ML-KEM-768 is required.
pub async fn connect_loopback(
    addr: SocketAddr,
    identity: &NodeIdentity,
) -> Result<Pq1Session<TcpStream>, NetError> {
    ensure_loopback(addr)?;
    let stream = TcpStream::connect(addr).await?;
    open_client(stream, identity, true).await
}

/// Dial loopback but omit ML-KEM. The channel does not open.
pub async fn connect_loopback_without_mlkem(
    addr: SocketAddr,
    identity: &NodeIdentity,
) -> Result<Pq1Session<TcpStream>, NetError> {
    ensure_loopback(addr)?;
    let stream = TcpStream::connect(addr).await?;
    open_client(stream, identity, false).await
}

fn ensure_loopback(addr: SocketAddr) -> Result<(), NetError> {
    if addr.ip().is_loopback() {
        Ok(())
    } else {
        Err(NetError::NotLoopback)
    }
}

/// One handshaken session, shared by later queries to the same peer.
pub struct PooledSession {
    inner: tokio::sync::Mutex<Pq1Session<TcpStream>>,
}

impl PooledSession {
    /// Search on the reused session.
    ///
    /// If `upper_bound` is already below the shared threshold, the call returns without
    /// taking the socket. A query that stops waiting does not cancel a frame already on
    /// the wire: that frame finishes in the background so the session stays usable.
    pub async fn search_if_competitive(
        self: &Arc<Self>,
        mut request: ShardSearchRequest,
        upper_bound: f32,
        threshold: &Arc<RisingThreshold>,
    ) -> Result<RemoteShardResult, NetError> {
        if cannot_beat(upper_bound, threshold.get()) {
            return Ok(stopped_shard());
        }
        let session = Arc::clone(self);
        let live = Arc::clone(threshold);
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut guard = session.inner.lock().await;
            if cannot_beat(upper_bound, live.get()) {
                let _ = tx.send(Ok(stopped_shard()));
                return;
            }
            request.threshold = request.threshold.max(live.get());
            let result = guard.shard_search(request).await;
            let _ = tx.send(result);
        });
        tokio::select! {
            biased;
            _ = threshold.wait_until_below(upper_bound) => Ok(stopped_shard()),
            result = rx => result.unwrap_or(Ok(stopped_shard())),
        }
    }

    /// Finish the write side so the peer's read returns.
    pub async fn shutdown(&self) -> Result<(), NetError> {
        self.inner.lock().await.shutdown().await
    }
}

/// One session per peer. [`SessionPool::cached`] does not dial.
pub struct SessionPool {
    sessions: RwLock<HashMap<[u8; 32], Arc<PooledSession>>>,
    gates: StdMutex<HashMap<[u8; 32], Arc<tokio::sync::Mutex<()>>>>,
    dials: AtomicU64,
}

impl SessionPool {
    /// Empty pool.
    pub fn new() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
            gates: StdMutex::new(HashMap::new()),
            dials: AtomicU64::new(0),
        }
    }

    /// Query path. The session opened earlier, or nothing. Does not handshake.
    pub fn cached(&self, node_id: &[u8; 32]) -> Option<Arc<PooledSession>> {
        self.sessions
            .read()
            .expect("sessions")
            .get(node_id)
            .cloned()
    }

    /// Handshakes performed. A reused peer does not increase this.
    pub fn dials(&self) -> u64 {
        self.dials.load(Ordering::Relaxed)
    }

    /// Background connect. A second call for the same peer returns the first session.
    pub async fn connect(
        &self,
        node_id: [u8; 32],
        addr: SocketAddr,
        identity: &NodeIdentity,
    ) -> Result<Arc<PooledSession>, NetError> {
        if let Some(existing) = self.cached(&node_id) {
            return Ok(existing);
        }
        let gate = self.gate(node_id);
        let _guard = gate.lock().await;
        if let Some(existing) = self.cached(&node_id) {
            return Ok(existing);
        }
        self.dials.fetch_add(1, Ordering::Relaxed);
        let session = connect_loopback(addr, identity).await?;
        // The handshake authenticates the peer. A caller-supplied id is not enough:
        // the same address must not be cached under a different peer.
        if session.peer_id() != node_id {
            return Err(NetError::ChannelClosed);
        }
        let pooled = Arc::new(PooledSession {
            inner: tokio::sync::Mutex::new(session),
        });
        self.sessions
            .write()
            .expect("sessions")
            .insert(node_id, Arc::clone(&pooled));
        Ok(pooled)
    }

    /// Run a fan-out plan. A non-local active shard uses the cached session.
    ///
    /// The node comes from [`MembershipCache::published_active`]. The query is
    /// [`PooledSession::search_if_competitive`] inside `execute_fanout`. A local
    /// active shard and a local backup use `local` and are not put on a session.
    /// This does not dial. A non-local active shard with no published node, or no
    /// cached session, returns [`NetError::ChannelClosed`] and is not searched locally.
    pub async fn search_fanout<L, Fut>(
        &self,
        args: FanoutArgs<'_>,
        upper_bound: impl Fn(usize) -> f32,
        local: L,
    ) -> Result<FanoutMerge, NetError>
    where
        L: Fn(usize, FanoutSource, Arc<RisingThreshold>) -> Fut + Sync,
        Fut: Future<Output = RemoteShardResult> + Send,
    {
        let FanoutArgs {
            membership,
            index,
            now,
            candidates,
            plan,
            request,
            k,
            shard_number,
        } = args;
        let mut remote = HashMap::new();
        for (shard_id, source) in &plan.calls {
            let local_active = candidates
                .iter()
                .any(|candidate| candidate.shard_id == *shard_id && candidate.active_local);
            if *source != FanoutSource::Active || local_active {
                continue;
            }
            let shard_u32 = u32::try_from(*shard_id).map_err(|_| NetError::ChannelClosed)?;
            let node = membership
                .published_active(index, shard_u32, now)
                .ok_or(NetError::ChannelClosed)?;
            let session = self.cached(&node).ok_or(NetError::ChannelClosed)?;
            remote.insert(*shard_id, session);
        }

        let mut bound_of = HashMap::with_capacity(plan.calls.len());
        for (shard_id, _) in &plan.calls {
            bound_of.insert(*shard_id, upper_bound(*shard_id));
        }
        let bound_of = Arc::new(bound_of);
        let drive_bounds = Arc::clone(&bound_of);
        let remote_error: Arc<StdMutex<Option<NetError>>> = Arc::new(StdMutex::new(None));
        let error_slot = Arc::clone(&remote_error);

        let merged = execute_fanout(
            plan,
            move |shard_id| drive_bounds.get(&shard_id).copied().unwrap_or(f32::MAX),
            k,
            shard_number,
            move |shard_id, source, threshold| {
                let session = remote.get(&shard_id).cloned();
                let request = request.clone();
                let upper = bound_of.get(&shard_id).copied().unwrap_or(f32::MAX);
                let error_slot = Arc::clone(&error_slot);
                let local_fut = if session.is_none() {
                    Some(local(shard_id, source, Arc::clone(&threshold)))
                } else {
                    None
                };
                async move {
                    if let Some(session) = session {
                        match session
                            .search_if_competitive(request, upper, &threshold)
                            .await
                        {
                            Ok(result) => result,
                            Err(err) => {
                                let mut slot = error_slot.lock().expect("remote");
                                if slot.is_none() {
                                    *slot = Some(err);
                                }
                                stopped_shard()
                            }
                        }
                    } else if let Some(local_fut) = local_fut {
                        local_fut.await
                    } else {
                        stopped_shard()
                    }
                }
            },
        )
        .await;

        if let Some(err) = remote_error.lock().expect("remote").take() {
            return Err(err);
        }
        Ok(merged)
    }

    fn gate(&self, node_id: [u8; 32]) -> Arc<tokio::sync::Mutex<()>> {
        let mut gates = self.gates.lock().expect("gates");
        Arc::clone(
            gates
                .entry(node_id)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }
}

impl Default for SessionPool {
    fn default() -> Self {
        Self::new()
    }
}
