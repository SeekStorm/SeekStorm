//! Swarm startup and shard search for the server.
//!
//! The swarm starts only when a node envelope is present. Without one, search
//! stays the local [`seekstorm::search::Search::search`] this process already runs.
//! A non-local active shard is queried through [`seekstorm_swarm_net::SessionPool::search_fanout`].

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use seekstorm::index::IndexArc;
use seekstorm::oplog::{IndexRole, ManifestQuery};
use seekstorm::remote_fanout::{
    FanoutMerge, FanoutSource, RankedHit, RemoteShardResult, ShardCandidate, ShardSearchRequest,
    plan_fanout, stopped_shard,
};
use seekstorm::search::{QueryType, ResultType, Search, SearchRequest, SearchResult};
use seekstorm_swarm_net::{
    Envelope, FanoutArgs, MembershipStore, MemoryDht, NodeIdentity, SessionPool, SwarmSecret,
    SwarmSettings, open,
};

const CACHE_TTL_SECS: u64 = 86_400;

static INSTALLED: OnceLock<Option<Arc<SwarmNode>>> = OnceLock::new();

/// Started swarm. Built only from a node envelope.
pub(crate) struct SwarmNode {
    pool: SessionPool,
    membership: Arc<MembershipStore>,
    settings: SwarmSettings,
    refresh: tokio::task::JoinHandle<()>,
}

impl Drop for SwarmNode {
    fn drop(&mut self) {
        self.refresh.abort();
    }
}

impl SwarmNode {
    /// Handshakes performed while starting. A later search does not dial.
    ///
    /// The production server does not read this. The envelope test does, to prove
    /// search reused the session opened at startup.
    #[cfg(test)]
    pub(crate) fn dials(&self) -> u64 {
        self.pool.dials()
    }

    /// Search local shards here and send each non-local active shard through the session pool.
    pub(crate) async fn search(
        &self,
        index: &IndexArc,
        request: SearchRequest<'_>,
    ) -> SearchResult {
        let query = request.query_string.to_string();
        let offset = request.offset;
        let length = request.length;
        let include_uncommitted = request.include_uncommitted;
        let query_type = request.query_type_default.clone();
        let (name, local_count, roles) = {
            let guard = index.read().await;
            let name = guard.index_config.name.clone();
            let local_count = guard.shard_count().await;
            let roles = (0..local_count)
                .map(|shard_id| guard.shard_role(shard_id))
                .collect::<Vec<_>>();
            (name, local_count, roles)
        };
        let shard_total = usize::try_from(self.settings.shard_count)
            .unwrap_or(local_count)
            .max(local_count)
            .max(1);
        let mut candidates = Vec::with_capacity(shard_total);
        for shard_id in 0..shard_total {
            let role = roles.get(shard_id).copied();
            candidates.push(ShardCandidate {
                shard_id,
                generation: None,
                local_backup_seq: matches!(role, Some(IndexRole::Backup)).then_some(0),
                active_local: role.is_some_and(|role| role != IndexRole::Backup),
            });
        }
        let manifest = manifest_for(&query, query_type);
        let plan = plan_fanout(&candidates, &manifest, include_uncommitted);
        let remote = plan.calls.iter().any(|(shard_id, source)| {
            *source == FanoutSource::Active
                && candidates
                    .iter()
                    .any(|candidate| candidate.shard_id == *shard_id && !candidate.active_local)
        });
        if !remote {
            return index.search(request).await;
        }

        let k = offset.saturating_add(length);
        let cache = self.membership.load();
        let now = unix_now();
        let index_local = Arc::clone(index);
        let query_local = query.clone();
        let shard_request = ShardSearchRequest {
            query: query.clone(),
            include_uncommitted,
            k,
            threshold: 0.0,
        };
        let merged = self
            .pool
            .search_fanout(
                FanoutArgs {
                    membership: &cache,
                    index: &name,
                    now,
                    candidates: &candidates,
                    plan: &plan,
                    request: shard_request,
                    k,
                    shard_number: shard_total as u64,
                },
                |_| f32::MAX,
                move |shard_id, _source, _threshold| {
                    let index_local = Arc::clone(&index_local);
                    let query_local = query_local.clone();
                    async move {
                        local_shard(
                            &index_local,
                            shard_id,
                            local_count,
                            &query_local,
                            include_uncommitted,
                            k,
                        )
                        .await
                    }
                },
            )
            .await;
        match merged {
            Ok(merged) => page_hits(&query, offset, length, merged),
            Err(_) => SearchResult {
                original_query: query.clone(),
                query,
                offset,
                length,
                ..Default::default()
            },
        }
    }
}

/// `None` when the node envelope is absent. No pool, no refresh, no dial.
pub(crate) async fn start_swarm(
    envelope: Option<&Envelope>,
    secret: &SwarmSecret,
    settings: &SwarmSettings,
) -> Option<Arc<SwarmNode>> {
    let envelope = envelope?;
    let announcement = open(envelope, secret, settings).ok()?;
    let membership = Arc::new(MembershipStore::new());
    let now = unix_now();
    membership.apply_gossip(
        std::slice::from_ref(envelope),
        secret,
        settings,
        now,
        CACHE_TTL_SECS,
    );
    let dht = Arc::new(Mutex::new(MemoryDht::default()));
    let refresh = membership.spawn_refresh(
        Arc::clone(&dht),
        secret.clone(),
        settings.clone(),
        CACHE_TTL_SECS,
    );
    let pool = SessionPool::new();
    let identity = NodeIdentity::generate();
    for address in &announcement.addresses {
        let Ok(addr) = address.parse::<SocketAddr>() else {
            continue;
        };
        if pool
            .connect(announcement.node_id, addr, &identity)
            .await
            .is_ok()
        {
            break;
        }
    }
    Some(Arc::new(SwarmNode {
        pool,
        membership,
        settings: settings.clone(),
        refresh,
    }))
}

/// Read `node_envelope` and start the swarm. Absent envelope leaves the server local.
pub(crate) async fn start_from_params(params: &HashMap<String, String>) -> Option<Arc<SwarmNode>> {
    let path = params.get("node_envelope")?;
    let bytes = std::fs::read(path).ok()?;
    let envelope = Envelope::from_bytes(&bytes).ok()?;
    let seed = parse_seed(params.get("swarm_seed")?)?;
    let shard_count = params.get("swarm_shard_count")?.parse().ok()?;
    let port = params.get("swarm_port")?.parse().ok()?;
    let indexes = params
        .get("swarm_indexes")?
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    if indexes.is_empty() {
        return None;
    }
    let settings = SwarmSettings {
        suite: "pq1".into(),
        shard_count,
        indexes,
        port,
    };
    start_swarm(Some(&envelope), &SwarmSecret::from_seed(seed), &settings).await
}

/// Remember the swarm started from the process envelope.
pub(crate) fn install(swarm: Arc<SwarmNode>) {
    let _ = INSTALLED.set(Some(swarm));
}

fn installed() -> Option<Arc<SwarmNode>> {
    INSTALLED.get().and_then(|slot| slot.clone())
}

/// Local search when no swarm is installed. Otherwise [`SwarmNode::search`].
pub(crate) async fn search_index(index: &IndexArc, request: SearchRequest<'_>) -> SearchResult {
    let swarm = installed();
    search_with(index, request, swarm.as_ref()).await
}

/// `swarm` is `None` when the node envelope was absent.
pub(crate) async fn search_with(
    index: &IndexArc,
    request: SearchRequest<'_>,
    swarm: Option<&Arc<SwarmNode>>,
) -> SearchResult {
    match swarm {
        Some(swarm) => swarm.search(index, request).await,
        None => index.search(request).await,
    }
}

/// Index search used by the HTTP and console paths.
#[allow(async_fn_in_trait)]
pub(crate) trait ServerSearch {
    /// Search through the swarm when a node envelope started it, otherwise locally.
    async fn search_swarm(&self, request: SearchRequest<'_>) -> SearchResult;
}

impl ServerSearch for IndexArc {
    async fn search_swarm(&self, request: SearchRequest<'_>) -> SearchResult {
        search_index(self, request).await
    }
}

fn manifest_for(query: &str, query_type: QueryType) -> ManifestQuery {
    let terms = query
        .split_whitespace()
        .filter(|term| !term.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    if terms.is_empty() {
        return ManifestQuery::Empty;
    }
    match query_type {
        QueryType::Intersection => ManifestQuery::And { terms },
        QueryType::Phrase => ManifestQuery::Phrase { terms },
        QueryType::Union | QueryType::Not => ManifestQuery::Or { terms },
    }
}

async fn local_shard(
    index: &IndexArc,
    shard_id: usize,
    local_count: usize,
    query: &str,
    include_uncommitted: bool,
    k: usize,
) -> RemoteShardResult {
    if local_count == 0 || shard_id >= local_count {
        return stopped_shard();
    }
    let result = index
        .search(
            SearchRequest::new(query)
                .length(k)
                .include_uncommitted(include_uncommitted)
                .result_type(ResultType::Topk),
        )
        .await;
    let hits = result
        .results
        .iter()
        .filter(|hit| local_count == 1 || hit.doc_id % local_count == shard_id)
        .map(|hit| RankedHit {
            local_id: (hit.doc_id / local_count) as u64,
            score: hit.score,
        })
        .collect();
    RemoteShardResult {
        seq: 1,
        hits,
        document_frequency: Vec::new(),
        sum_doc_length: result.count as u64,
        doc_count: result.count as u64,
        facets: Vec::new(),
        closed: false,
    }
}

fn page_hits(query: &str, offset: usize, length: usize, merged: FanoutMerge) -> SearchResult {
    let mut hits = merged.hits;
    let count_total = hits.len();
    if offset < hits.len() {
        hits.drain(..offset);
    } else {
        hits.clear();
    }
    if length < hits.len() {
        hits.truncate(length);
    }
    let result = SearchResult {
        original_query: query.to_string(),
        query: query.to_string(),
        offset,
        length,
        count: hits.len(),
        count_total,
        ..Default::default()
    };
    if hits.is_empty() {
        return result;
    }
    let Ok(mut value) = serde_json::to_value(&result) else {
        return result;
    };
    value["results"] = serde_json::Value::Array(hits.into_iter().map(hit_value).collect());
    serde_json::from_value(value).unwrap_or(result)
}

fn hit_value(hit: seekstorm::remote_fanout::MergedHit) -> serde_json::Value {
    #[cfg(feature = "vb")]
    {
        serde_json::json!({
            "doc_id": hit.doc_id,
            "score": hit.score,
            "field_id": 0,
            "chunk_id": 0,
            "level_id": 0,
            "shard_id": 0,
            "cluster_id": 0,
            "cluster_score": 0.0,
            "vector_score": 0.0,
            "lexical_score": hit.score,
            "source": "Lexical",
        })
    }
    #[cfg(not(feature = "vb"))]
    {
        serde_json::json!({
            "doc_id": hit.doc_id,
            "score": hit.score,
        })
    }
}

fn parse_seed(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    let mut seed = [0u8; 32];
    for (index, byte) in seed.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(seed)
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use seekstorm::index::IndexDocument;
    use seekstorm::prelude::*;
    use seekstorm::remote_fanout::RemoteShardResult;
    use seekstorm_swarm_net::{
        Announcement, ClientRequest, NodeIdentity, ServerReply, ShardClaim, ShardRole, SwarmSecret,
        SwarmSettings, listen_loopback, seal, serve,
    };

    fn settings() -> SwarmSettings {
        SwarmSettings {
            suite: "pq1".into(),
            shard_count: 2,
            indexes: vec!["notes".into()],
            port: 7401,
        }
    }

    fn now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs())
            .unwrap_or(0)
    }

    struct TempDir(PathBuf);

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Without a node envelope the server does not start the swarm, does not call
    /// [`seekstorm_swarm_net::SessionPool::search_fanout`], and does not query a
    /// non-local active shard through that session. Search stays the local search.
    /// With the envelope, that non-local active shard is queried through the session.
    #[tokio::test]
    async fn node_envelope_gates_swarm_search() {
        let root = TempDir(std::env::temp_dir().join(format!(
            "seekstorm-server-envelope-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )));
        std::fs::create_dir_all(&root.0).unwrap();

        let schema = vec![SchemaField::new("body")];
        let index = create_index(
            &root.0.join("notes"),
            IndexConfig {
                name: "notes".to_string(),
                stop_words: StopwordType::None,
                frequent_words: FrequentwordType::None,
                ngram_indexing: 0,
                ..Default::default()
            },
            &schema,
            &[],
        )
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap();
        let document: Document =
            serde_json::from_str(r#"{"body":"sharedtoken onlylocal"}"#).unwrap();
        index
            .index_document(document, FileType::None)
            .await
            .unwrap();
        index.commit().await.unwrap();

        let secret = SwarmSecret::from_seed([7u8; 32]);
        let settings = settings();
        let calls = Arc::new(AtomicUsize::new(0));
        let (listener, addr) = listen_loopback().await.unwrap();
        assert!(addr.ip().is_loopback());
        let server_id = NodeIdentity::generate();
        let remote_id = server_id.node_id();
        let envelope = seal(
            &Announcement {
                node_id: remote_id,
                addresses: vec![addr.to_string()],
                expires_unix: now().saturating_add(10_000),
                shards: vec![ShardClaim {
                    index: "notes".into(),
                    shard_id: 1,
                    role: ShardRole::Active,
                    seq: 5,
                    generation: 5,
                    fencing: 1,
                }],
            },
            &secret,
            &settings,
            &server_id,
        )
        .unwrap();
        let calls_srv = Arc::clone(&calls);
        let server = tokio::spawn(async move {
            let (socket, peer) = listener.accept().await.unwrap();
            assert!(peer.ip().is_loopback());
            serve(socket, &server_id, move |request| {
                let calls_srv = Arc::clone(&calls_srv);
                Box::pin(async move {
                    match request {
                        ClientRequest::ShardSearch { request } => {
                            calls_srv.fetch_add(1, Ordering::SeqCst);
                            assert_eq!(request.query, "sharedtoken");
                            ServerReply::Search {
                                result: RemoteShardResult {
                                    seq: 5,
                                    hits: vec![seekstorm::remote_fanout::RankedHit {
                                        local_id: 4,
                                        score: 3.0,
                                    }],
                                    document_frequency: vec![],
                                    sum_doc_length: 2,
                                    doc_count: 1,
                                    facets: vec![],
                                    closed: false,
                                },
                            }
                        }
                        ClientRequest::OplogPull { .. } => ServerReply::Oplog { records: vec![] },
                    }
                })
            })
            .await
        });

        let query = "sharedtoken";
        let request = SearchRequest::new(query)
            .length(10)
            .include_uncommitted(false)
            .result_type(ResultType::Topk);
        let local = index.search(request.clone()).await;

        assert!(
            super::start_swarm(None, &secret, &settings).await.is_none(),
            "a missing node envelope started the swarm"
        );
        let without = super::search_with(&index, request.clone(), None).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "a non-local active shard was queried through the session without a node envelope"
        );
        assert_eq!(without.query, local.query);
        assert_eq!(without.count, local.count);
        assert_eq!(without.count_total, local.count_total);
        assert_eq!(without.results.len(), local.results.len());
        assert!(!local.results.is_empty(), "local search returned no hits");
        for (got, expected) in without.results.iter().zip(local.results.iter()) {
            assert_eq!(got.doc_id, expected.doc_id);
            assert_eq!(got.score, expected.score);
        }

        let swarm = super::start_swarm(Some(&envelope), &secret, &settings)
            .await
            .expect("a node envelope did not start the swarm");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "starting the swarm queried the session before search"
        );
        let dials = swarm.dials();
        assert!(
            dials >= 1,
            "the swarm did not keep a session for the published node"
        );
        let _remote = super::search_with(&index, request, Some(&swarm)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the non-local active shard was not queried through SessionPool::search_fanout"
        );
        assert_eq!(
            swarm.dials(),
            dials,
            "search opened a new session instead of SessionPool::search_fanout"
        );

        drop(swarm);
        server.abort();
        index.close().await;
    }
}
