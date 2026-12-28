//! An index can only be searched with the hash function it was created with.
//! `open_index` and `create_index` must refuse an existing index with a different hash, instead of silently finding nothing.

use std::{fs, path::Path};

use seekstorm::commit::Commit;
use seekstorm::index::{
    Close, Document, INDEX_FORMAT_VERSION_MAJOR, IndexConfig, IndexDocuments, SchemaField,
    create_index, open_index,
};
use seekstorm::search::{QueryType, ResultType, Search, SearchMode, SearchRequest};
use serde_json::{Value, json};

fn schema() -> Vec<SchemaField> {
    serde_json::from_str(
        r#"[{"field":"body","field_type":"Text","store":false,"index_lexical":true}]"#,
    )
    .unwrap()
}

async fn create(path: &Path) {
    let _ = fs::remove_dir_all(path);
    fs::create_dir_all(path).unwrap();
    let index_arc = create_index(path, IndexConfig::new("hash_test"), &schema(), &[])
        .mute(true)
        .force_shard_number(2)
        .await
        .unwrap();
    let docs: Vec<Document> = (0..10)
        .map(|i| {
            serde_json::from_value(json!({"body": format!("griffith observatory {i}")})).unwrap()
        })
        .collect();
    index_arc.index_documents(docs).await;
    index_arc.commit().await;
    index_arc.close().await;
}

fn read_json(path: &Path) -> Value {
    serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
}

/// Changes index.json of the root index, or of a shard.
fn change(path: &Path, change: impl Fn(&mut Value)) {
    let mut value = read_json(path);
    change(&mut value);
    fs::write(path, value.to_string()).unwrap();
}

async fn open_error(path: &Path) -> String {
    match open_index(path).await {
        Ok(_) => panic!("incompatible index was opened"),
        Err(err) => err,
    }
}

/// The versions are constants in the code: they must follow the dependency in Cargo.toml.
fn major_version_in_cargo_toml(dependency: &str) -> u64 {
    let cargo_toml =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml")).unwrap();
    let line = cargo_toml
        .lines()
        .find(|line| {
            line.split_once('=')
                .is_some_and(|(name, rest)| name.trim() == dependency && rest.contains("version"))
        })
        .unwrap();
    let version = line.split("version").nth(1).unwrap();
    let version = version.split('"').nth(1).unwrap();
    // skip a leading version operator, e.g. "=5.0.0"
    let version = version.trim_start_matches(|c: char| !c.is_ascii_digit());
    version.split('.').next().unwrap().parse().unwrap()
}

#[tokio::test]
async fn matching_hash_opens_and_finds_documents() {
    let path = Path::new("tests/index_hash_match/");
    create(path).await;

    for file in ["index.json", "shards/0/index.json", "shards/1/index.json"] {
        let config = read_json(&path.join(file));
        let hash_type = config["hash_type"].as_str().unwrap();
        assert!(hash_type == "gxhash" || hash_type == "ahash");
        assert_eq!(
            config["hash_version_major"].as_u64().unwrap(),
            major_version_in_cargo_toml(hash_type),
            "HASH_VERSION_MAJOR in index.rs doesn't match Cargo.toml"
        );
        assert_eq!(config["hash_fingerprint"].as_str().unwrap().len(), 16);
        assert_eq!(config["name"], "hash_test");
    }

    let index_arc = open_index(path).await.unwrap();
    let result = index_arc
        .search(SearchRequest {
            query_string: "griffith",
            query_type_default: QueryType::Intersection,
            search_mode: SearchMode::Lexical,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.count_total, 10);
    index_arc.close().await;
    let _ = fs::remove_dir_all(path);
}

#[tokio::test]
async fn different_hash_is_refused() {
    let path = Path::new("tests/index_hash_mismatch/");
    create(path).await;
    let root = path.join("index.json");
    let original = fs::read_to_string(&root).unwrap();

    let changes: [(&str, Value); 3] = [
        ("hash_type", json!("otherhash")),
        ("hash_version_major", json!(99)),
        ("hash_fingerprint", json!("0000000000000000")),
    ];
    for (key, value) in changes {
        change(&root, |config| config[key] = value.clone());
        let changed = fs::read_to_string(&root).unwrap();

        let err = open_error(path).await;
        assert!(err.contains("incompatible index hash"), "{key}: {err}");

        // create_index must not relabel the existing index with the current hash
        let created = create_index(path, IndexConfig::new("hash_test"), &schema(), &[])
            .mute(true)
            .force_shard_number(2)
            .await;
        assert!(created.is_err(), "{key}: create_index accepted the index");
        assert_eq!(fs::read_to_string(&root).unwrap(), changed);

        fs::write(&root, &original).unwrap();
    }

    // hash information missing
    change(&root, |config| {
        config.as_object_mut().unwrap().remove("hash_type");
    });
    let err = open_error(path).await;
    assert!(err.contains("incompatible index hash"), "{err}");
    fs::write(&root, &original).unwrap();

    // unchanged index still opens
    open_index(path).await.unwrap().close().await;
    let _ = fs::remove_dir_all(path);
}

#[tokio::test]
async fn previous_index_format_is_refused() {
    let path = Path::new("tests/index_hash_old_format/");
    create(path).await;

    let index_bin = path.join("index.bin");
    let mut bytes = fs::read(&index_bin).unwrap();
    bytes[0..2].copy_from_slice(&(INDEX_FORMAT_VERSION_MAJOR - 1).to_le_bytes());
    fs::write(&index_bin, bytes).unwrap();
    // indexes in the old format have no hash information: the format has to be reported, not the hash
    change(&path.join("index.json"), |config| {
        let config = config.as_object_mut().unwrap();
        config.retain(|key, _| !key.starts_with("hash_"));
    });

    let err = open_error(path).await;
    assert!(err.contains("incompatible index format version"), "{err}");
    let _ = fs::remove_dir_all(path);
}
