//! MCP mutation and error-path coverage over stdio.

mod common;

use serde_json::{Value, json};
use tempfile::tempdir;

use common::{McpProcess, content_text};

fn test_index_config() -> Value {
    json!({
        "index_config": {
            "name": "mcp_mutations",
            "lexical_similarity": "Bm25f",
            "tokenizer": "UnicodeAlphanumericFolded"
        },
        "schema": [
            {"field": "title", "store": true, "index_lexical": true, "field_type": "Text", "boost": 5},
            {"field": "body", "store": true, "index_lexical": true, "field_type": "Text", "longest": true},
            {"field": "source", "store": true, "index_lexical": false, "field_type": "Text"}
        ]
    })
}

fn tool_json(result: &Value) -> Value {
    serde_json::from_str(content_text(result))
        .unwrap_or_else(|err| panic!("tool result is not JSON: {err}: {}", content_text(result)))
}

#[tokio::test]
async fn delete_document_drops_it_from_search_and_clear_empties_the_index() {
    let directory = tempdir().expect("temporary index directory");
    let startup_path = directory.path().join("startup-index");
    let active_path = directory.path().join("custom-index");
    let ndjson_path = directory.path().join("documents.ndjson");
    tokio::fs::write(
        &ndjson_path,
        concat!(
            "{\"title\":\"Nebula guide\",\"body\":\"Nebula search material\",\"source\":\"ndjson\"}\n",
            "{\"title\":\"Quasar guide\",\"body\":\"Quasar search material\",\"source\":\"array\"}\n",
        ),
    )
    .await
    .expect("write NDJSON fixture");

    let mut client = McpProcess::launch(&startup_path).await;
    let created = client
        .call_tool(
            "create_index",
            json!({"index_path": active_path, "config": test_index_config()}),
        )
        .await;
    assert_eq!(created["isError"], false);

    let ingested = client
        .call_tool("ingest_json", json!({"path": ndjson_path}))
        .await;
    assert_eq!(ingested["isError"], false);
    let ingested_text = content_text(&ingested);
    assert!(
        ingested_text.contains("Indexed 2 document"),
        "ingest count: {ingested_text}"
    );

    let nebula = client
        .call_tool(
            "search",
            json!({"query": "nebula", "search_mode": "Lexical", "return_documents": {}}),
        )
        .await;
    let nebula_response = tool_json(&nebula);
    assert_eq!(nebula_response["result_count_total"], 1);
    let nebula_id = nebula_response["results"][0]["_id"]
        .as_u64()
        .expect("nebula document id");
    assert_eq!(nebula_response["results"][0]["title"], "Nebula guide");

    let deleted = client
        .call_tool("delete_document", json!({"doc_id": nebula_id}))
        .await;
    assert_eq!(deleted["isError"], false);
    assert!(content_text(&deleted).contains(&nebula_id.to_string()));

    let nebula_after = client
        .call_tool(
            "search",
            json!({"query": "nebula", "search_mode": "Lexical", "return_documents": {}}),
        )
        .await;
    let nebula_after_response = tool_json(&nebula_after);
    assert_eq!(nebula_after_response["result_count_total"], 0);
    assert_eq!(
        nebula_after_response["results"].as_array().unwrap().len(),
        0
    );

    let quasar = client
        .call_tool(
            "search",
            json!({"query": "quasar", "search_mode": "Lexical", "return_documents": {}}),
        )
        .await;
    let quasar_response = tool_json(&quasar);
    assert_eq!(quasar_response["result_count_total"], 1);
    let quasar_id = quasar_response["results"][0]["_id"]
        .as_u64()
        .expect("quasar document id");
    assert_ne!(quasar_id, nebula_id);
    assert_eq!(quasar_response["results"][0]["title"], "Quasar guide");

    let fetched = client
        .call_tool("get_document", json!({"doc_id": quasar_id}))
        .await;
    assert_eq!(fetched["isError"], false);
    let fetched_doc = tool_json(&fetched);
    assert_eq!(fetched_doc["title"], "Quasar guide");
    assert_eq!(fetched_doc["source"], "array");

    let cleared = client.call_tool("clear_index", json!({})).await;
    assert_eq!(cleared["isError"], false);
    assert_eq!(content_text(&cleared), "Index cleared");

    let quasar_after = client
        .call_tool(
            "search",
            json!({"query": "quasar", "search_mode": "Lexical"}),
        )
        .await;
    let quasar_after_response = tool_json(&quasar_after);
    assert_eq!(quasar_after_response["result_count_total"], 0);

    client.shutdown().await;
}

#[tokio::test]
async fn missing_ingest_file_and_missing_document_are_errors() {
    let directory = tempdir().expect("temporary index directory");
    let mut client = McpProcess::launch(&directory.path().join("startup-index")).await;

    let missing_path = directory.path().join("does-not-exist.ndjson");
    let missing_file = client
        .call_tool("ingest_json", json!({"path": missing_path}))
        .await;
    assert_eq!(missing_file["isError"], true);
    let missing_file_text = content_text(&missing_file);
    assert!(
        missing_file_text.contains("file does not exist"),
        "error text: {missing_file_text}"
    );

    let missing_doc = client
        .call_tool("get_document", json!({"doc_id": 999_999}))
        .await;
    assert_eq!(missing_doc["isError"], true);
    let missing_doc_text = content_text(&missing_doc);
    assert!(
        missing_doc_text.contains("not found"),
        "error text: {missing_doc_text}"
    );

    client.shutdown().await;
}
