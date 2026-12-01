//! Self-contained HTTP mutation and auth tests.
//! Each test binds its own port and index directory, then kills the server.
//!
//! PDF index/get is not covered: indexing a PDF needs a Pdfium library next to
//! the server binary, which is not part of the workspace.

use seekstorm_client_rs::*;
use std::{env, fs, path::PathBuf, process::Stdio, sync::Once, time::Duration};
use tokio::process::{Child, Command};
use tokio::time::sleep;

/// SHA-256 of the test secret `1234`, which the spawned server is forced to use.
const MASTER_API_KEY: &str = "A6xnQhbz4Vx2HuGl4lXwZ5U2I8iziLRFnhP5eNfIRvQ=";

fn server_binary_path() -> PathBuf {
    let mut path = if let Some(target_dir) = env::var_os("CARGO_TARGET_DIR") {
        PathBuf::from(target_dir)
    } else {
        let mut path = env::current_dir().expect("current directory");
        path.pop();
        path.push("target");
        path
    };
    path.push(if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    });
    path.push(if cfg!(target_os = "windows") {
        "seekstorm_server.exe"
    } else {
        "seekstorm_server"
    });
    path
}

fn ensure_server_built() {
    static BUILD: Once = Once::new();
    BUILD.call_once(|| {
        let mut build = std::process::Command::new("cargo");
        build.args(["build", "-p", "seekstorm_server"]);
        if !cfg!(debug_assertions) {
            build.arg("--release");
        }
        // Cargo test exports CARGO_MANIFEST_DIR. Leaving it set dirties the
        // server build and forces a full release rebuild on every run.
        for (key, _) in env::vars_os() {
            let name = key.to_string_lossy();
            if name.starts_with("CARGO_") && name != "CARGO_TARGET_DIR" {
                build.env_remove(key);
            }
        }
        let status = build
            .status()
            .expect("run cargo build for seekstorm_server");
        assert!(
            status.success(),
            "failed to build seekstorm_server for HTTP tests"
        );
    });
}

struct RunningServer {
    child: Child,
    index_path: PathBuf,
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        let _ = fs::remove_dir_all(&self.index_path);
    }
}

impl RunningServer {
    async fn start(port: u16) -> Self {
        ensure_server_built();
        let binary = server_binary_path();
        assert!(
            binary.exists(),
            "server binary not found at {}",
            binary.display()
        );

        let index_path =
            env::temp_dir().join(format!("seekstorm-http-{port}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&index_path);

        let child = Command::new(&binary)
            .arg("local_ip=127.0.0.1")
            .arg(format!("local_port={port}"))
            .arg(format!("index_path={}", index_path.display()))
            .env("MASTER_KEY_SECRET", "1234")
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn seekstorm_server");

        Self { child, index_path }
    }

    async fn shutdown(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        let _ = fs::remove_dir_all(&self.index_path);
    }
}

struct Fixture {
    server: RunningServer,
    client: RestClient,
    base_url: String,
    apikey: String,
    index_id: u64,
}

impl Fixture {
    async fn start(port: u16) -> Self {
        let server = RunningServer::start(port).await;
        let client = RestClient::new();
        let base_url = format!("http://127.0.0.1:{port}");

        let mut live = None;
        for _ in 0..100 {
            match client.live(&base_url).await {
                Ok(body) => {
                    live = Some(body);
                    break;
                }
                Err(_) => sleep(Duration::from_millis(100)).await,
            }
        }
        assert!(live.is_some(), "server on {base_url} did not become ready");

        let quota = ApikeyQuotaObject {
            indices_max: 10,
            indices_size_max: 100_000_000_000,
            documents_max: 100_000_000,
            operations_max: 1_000_000_000,
            rate_limit: None,
            demo: true,
            ..Default::default()
        };
        let apikey = client
            .create_apikey(&base_url, MASTER_API_KEY, &quota)
            .await
            .expect("create apikey");

        let schema = serde_json::from_str(
            r#"[{"field":"title","field_type":"Text","store":true,"index_lexical":true},
                {"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}]"#,
        )
        .unwrap();
        let create_index_request = CreateIndexRequest {
            index_config: IndexConfig {
                name: format!("http_mutations_{port}"),
                lexical_similarity: LexicalSimilarity::Bm25f,
                tokenizer: TokenizerType::UnicodeAlphanumeric,
                stemmer: StemmerType::None,
                frequent_words: FrequentwordType::English,
                ..Default::default()
            },
            schema,
            synonyms: Vec::new(),
        };
        let index_id = client
            .create_index(&base_url, &apikey, &create_index_request)
            .await
            .expect("create index");
        assert_eq!(index_id, 0);

        Self {
            server,
            client,
            base_url,
            apikey,
            index_id,
        }
    }

    async fn index_committed(&self, documents_json: &str, expected_count: u64) {
        let documents: Vec<Document> = serde_json::from_str(documents_json).unwrap();
        // The index route still returns a JSON Result. Commit returns the bare count.
        let indexed = self
            .client
            .index_documents(&self.base_url, &self.apikey, self.index_id, &documents)
            .await;
        let committed = self
            .client
            .commit_index(&self.base_url, &self.apikey, self.index_id)
            .await
            .expect("commit index");
        assert_eq!(
            committed, expected_count,
            "indexed {expected_count} documents, index call returned {indexed:?}"
        );
    }

    async fn search(&self, query: &str) -> SearchResult {
        self.client
            .query_index(
                &self.base_url,
                &self.apikey,
                self.index_id,
                SearchRequest {
                    query_string: query,
                    offset: 0,
                    length: 10,
                    result_type: ResultType::TopkCount,
                    include_uncommitted: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap_or_else(|error| panic!("query '{query}' failed: {error:?}"))
    }

    async fn get_doc(&self, doc_id: u64) -> Result<Document, (reqwest::StatusCode, String)> {
        let request = GetDocumentRequest {
            query_terms: Vec::new(),
            highlights: Vec::new(),
            fields: Vec::new(),
            distance_fields: Vec::new(),
        };
        self.client
            .get_document(
                &self.base_url,
                &self.apikey,
                self.index_id,
                doc_id,
                &request,
            )
            .await
    }
}

fn document_id(document: &Document) -> u64 {
    document
        .get("_id")
        .and_then(serde_json::Value::as_u64)
        .expect("search result _id")
}

fn field_str<'a>(document: &'a Document, field: &str) -> &'a str {
    document
        .get(field)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_else(|| panic!("missing string field {field}"))
}

#[tokio::test]
async fn delete_document_removes_it_and_keeps_the_other() {
    let fixture = Fixture::start(18081).await;
    fixture
        .index_committed(
            r#"[{"title":"keep title","body":"keepbodytoken"},
                {"title":"drop title","body":"dropbodytoken"}]"#,
            2,
        )
        .await;

    let drop_hits = fixture.search("dropbodytoken").await;
    assert_eq!(drop_hits.count_total, 1);
    assert_eq!(drop_hits.documents.len(), 1);
    let drop_id = document_id(&drop_hits.documents[0]);

    let keep_hits = fixture.search("keepbodytoken").await;
    assert_eq!(keep_hits.count_total, 1);
    let keep_id = document_id(&keep_hits.documents[0]);
    assert_ne!(drop_id, keep_id);

    let remaining = fixture
        .client
        .delete_document_by_docid(
            &fixture.base_url,
            &fixture.apikey,
            fixture.index_id,
            drop_id,
        )
        .await
        .expect("delete document");
    assert_eq!(remaining, 2);

    let after_drop = fixture.search("dropbodytoken").await;
    assert_eq!(after_drop.count_total, 0);
    assert!(after_drop.documents.is_empty());

    let missing = fixture.get_doc(drop_id).await.unwrap_err();
    assert_eq!(missing.0, reqwest::StatusCode::NOT_FOUND);

    let after_keep = fixture.search("keepbodytoken").await;
    assert_eq!(after_keep.count_total, 1);
    assert_eq!(after_keep.documents.len(), 1);
    assert_eq!(document_id(&after_keep.documents[0]), keep_id);
    assert_eq!(field_str(&after_keep.documents[0], "body"), "keepbodytoken");

    let kept = fixture.get_doc(keep_id).await.expect("kept document");
    assert_eq!(field_str(&kept, "body"), "keepbodytoken");
    assert_eq!(field_str(&kept, "title"), "keep title");

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn update_document_replaces_the_stored_field() {
    let fixture = Fixture::start(18082).await;
    fixture
        .index_committed(r#"[{"title":"original title","body":"originaltoken"}]"#, 1)
        .await;

    let before = fixture.search("originaltoken").await;
    assert_eq!(before.count_total, 1);
    let old_id = document_id(&before.documents[0]);

    let replacement: Document =
        serde_json::from_str(r#"{"title":"replacement title","body":"replacementtoken"}"#).unwrap();
    let updated = fixture
        .client
        .update_document(
            &fixture.base_url,
            &fixture.apikey,
            fixture.index_id,
            (old_id, replacement),
        )
        .await
        .expect("update document");
    // Indexing the replacement is finished by the time commit acquires the shard.
    // The count returned by update itself can still be the pre-index value.
    assert!(
        (1..=2).contains(&updated),
        "update returned indexed count {updated}"
    );

    let committed = fixture
        .client
        .commit_index(&fixture.base_url, &fixture.apikey, fixture.index_id)
        .await
        .expect("commit after update");
    assert_eq!(committed, 2);

    let old_query = fixture.search("originaltoken").await;
    assert_eq!(old_query.count_total, 0);
    assert!(old_query.documents.is_empty());
    let missing = fixture.get_doc(old_id).await.unwrap_err();
    assert_eq!(missing.0, reqwest::StatusCode::NOT_FOUND);

    let after = fixture.search("replacementtoken").await;
    assert_eq!(after.count_total, 1);
    assert_eq!(after.documents.len(), 1);
    let new_id = document_id(&after.documents[0]);
    assert_ne!(new_id, old_id);
    assert_eq!(field_str(&after.documents[0], "body"), "replacementtoken");
    assert_eq!(field_str(&after.documents[0], "title"), "replacement title");

    let fetched = fixture.get_doc(new_id).await.expect("updated document");
    assert_eq!(field_str(&fetched, "body"), "replacementtoken");
    assert_eq!(field_str(&fetched, "title"), "replacement title");

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn document_iterator_returns_indexed_document_ids() {
    let fixture = Fixture::start(18083).await;
    fixture
        .index_committed(
            r#"[{"title":"first title","body":"firstiteratortoken"},
                {"title":"second title","body":"seconditeratortoken"}]"#,
            2,
        )
        .await;

    let first = fixture.search("firstiteratortoken").await;
    let second = fixture.search("seconditeratortoken").await;
    assert_eq!(first.count_total, 1);
    assert_eq!(second.count_total, 1);
    let mut expected = vec![
        document_id(&first.documents[0]),
        document_id(&second.documents[0]),
    ];
    expected.sort_unstable();

    let iterator = fixture
        .client
        .document_iterator(
            &fixture.base_url,
            &fixture.apikey,
            fixture.index_id,
            GetIteratorRequest {
                document_id: None,
                skip: 0,
                take: 10,
                include_deleted: false,
                include_document: true,
                fields: Vec::new(),
            },
        )
        .await
        .expect("document iterator");

    assert_eq!(iterator.results.len(), 2);
    let mut ids: Vec<u64> = iterator.results.iter().map(|item| item.doc_id).collect();
    ids.sort_unstable();
    assert_eq!(ids, expected);

    let bodies: Vec<&str> = iterator
        .results
        .iter()
        .filter_map(|item| item.doc.as_ref())
        .map(|doc| field_str(doc, "body"))
        .collect();
    assert_eq!(bodies.len(), 2);
    assert!(bodies.contains(&"firstiteratortoken"));
    assert!(bodies.contains(&"seconditeratortoken"));

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn invalid_or_missing_apikey_is_rejected() {
    let server = RunningServer::start(18084).await;
    let client = RestClient::new();
    let base_url = "http://127.0.0.1:18084";

    let mut ready = false;
    for _ in 0..100 {
        if client.live(base_url).await.is_ok() {
            ready = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(ready, "auth server did not become ready");

    let invalid = client
        .get_index_info(base_url, "not-a-valid-apikey", 0)
        .await
        .expect_err("invalid apikey must be rejected");
    assert_eq!(invalid.0, reqwest::StatusCode::UNAUTHORIZED);
    assert_eq!(invalid.1, "apikey invalid or missing");

    let missing = client
        .client
        .get(format!("{base_url}/api/v1/index/0"))
        .send()
        .await
        .expect("request without apikey header");
    assert_eq!(missing.status(), reqwest::StatusCode::UNAUTHORIZED);
    let missing_body = missing.text().await.expect("read auth failure body");
    assert_eq!(missing_body, "apikey invalid or missing");

    server.shutdown().await;
}

#[tokio::test]
async fn empty_master_key_secret_exits_without_becoming_ready() {
    ensure_server_built();
    let binary = server_binary_path();
    assert!(
        binary.exists(),
        "server binary not found at {}",
        binary.display()
    );

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a free port");
    let port = listener.local_addr().expect("free port address").port();
    drop(listener);

    let index_path = env::temp_dir().join(format!(
        "seekstorm-empty-secret-{port}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&index_path);

    let child = Command::new(&binary)
        .arg("local_ip=127.0.0.1")
        .arg(format!("local_port={port}"))
        .arg(format!("index_path={}", index_path.display()))
        .env("MASTER_KEY_SECRET", "")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn seekstorm_server");

    let became_ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = std::sync::Arc::clone(&became_ready);
    let base_url = format!("http://127.0.0.1:{port}");
    let probe_url = base_url.clone();
    let probe = tokio::spawn(async move {
        let client = RestClient::new();
        for _ in 0..100 {
            if client.live(&probe_url).await.is_ok() {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    });

    let output = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
        .await
        .expect("server with an empty MASTER_KEY_SECRET should exit")
        .expect("wait for server process");
    probe.abort();
    let _ = fs::remove_dir_all(&index_path);

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stdout.contains("MASTER_KEY_SECRET") || stderr.contains("MASTER_KEY_SECRET"),
        "expected MASTER_KEY_SECRET in server output\nstdout: {stdout}\nstderr: {stderr}"
    );
    assert!(
        !became_ready.load(std::sync::atomic::Ordering::SeqCst),
        "live endpoint became ready with an empty MASTER_KEY_SECRET"
    );

    let client = RestClient::new();
    assert!(
        client.live(&base_url).await.is_err(),
        "live endpoint is ready after an empty MASTER_KEY_SECRET"
    );
}
