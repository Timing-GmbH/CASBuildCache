//! Integration tests for the CAS Build Cache gRPC services
//!
//! These tests spin up a real server on a Unix socket and make gRPC calls to it.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use hyper_util::rt::TokioIo;
use tempfile::TempDir;
use tokio::net::UnixListener;
use tokio::time::sleep;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

use cas_build_cache::proto::cas::{
    casdb_service_client::CasdbServiceClient, CasBlob, CasBytes, CasGetRequest, CasLoadRequest,
    CasObject, CasPutRequest, CasSaveRequest,
};
use cas_build_cache::proto::cas::cas_get_response::Outcome as GetOutcome;
use cas_build_cache::proto::cas::cas_load_response::Outcome as LoadOutcome;
use cas_build_cache::proto::kv::{
    key_value_db_client::KeyValueDbClient, GetValueRequest, PutValueRequest, Value,
};
use cas_build_cache::proto::kv::get_value_response::Outcome as KvGetOutcome;
use cas_build_cache::service::{CasService, KvService};
use cas_build_cache::storage::memory::{MemoryCasStore, MemoryKvStore};
use cas_build_cache::storage::{CasStore, KvStore};

/// Helper to create test services and socket
struct TestServer {
    _temp_dir: TempDir,
    socket_path: PathBuf,
}

impl TestServer {
    async fn new() -> Self {
        let temp_dir = TempDir::new().unwrap();
        let socket_path = temp_dir.path().join("test.sock");

        // Create stores
        let cas_store: Arc<dyn CasStore> =
            Arc::new(MemoryCasStore::new(temp_dir.path().join("exports")));
        let kv_store: Arc<dyn KvStore> = Arc::new(MemoryKvStore::new(false));

        // Create services
        let cas_service = CasService::new(
            cas_store.clone(),
            temp_dir.path().join("exports"),
            true,
        );
        let kv_service = KvService::new(kv_store.clone());

        // Start server in background
        let listener = UnixListener::bind(&socket_path).unwrap();
        let incoming = UnixListenerStream::new(listener);

        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(
                    cas_build_cache::proto::cas::casdb_service_server::CasdbServiceServer::new(
                        cas_service,
                    ),
                )
                .add_service(
                    cas_build_cache::proto::kv::key_value_db_server::KeyValueDbServer::new(
                        kv_service,
                    ),
                )
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });

        // Give server time to start
        sleep(Duration::from_millis(50)).await;

        Self {
            _temp_dir: temp_dir,
            socket_path,
        }
    }

    async fn connect_cas(&self) -> CasdbServiceClient<Channel> {
        let socket_path = self.socket_path.clone();
        let channel = Endpoint::try_from("http://[::]:50051")
            .unwrap()
            .connect_with_connector(service_fn(move |_: Uri| {
                let socket_path = socket_path.clone();
                async move {
                    let stream = tokio::net::UnixStream::connect(socket_path).await?;
                    Ok::<_, std::io::Error>(TokioIo::new(stream))
                }
            }))
            .await
            .unwrap();

        CasdbServiceClient::new(channel)
    }

    async fn connect_kv(&self) -> KeyValueDbClient<Channel> {
        let socket_path = self.socket_path.clone();
        let channel = Endpoint::try_from("http://[::]:50051")
            .unwrap()
            .connect_with_connector(service_fn(move |_: Uri| {
                let socket_path = socket_path.clone();
                async move {
                    let stream = tokio::net::UnixStream::connect(socket_path).await?;
                    Ok::<_, std::io::Error>(TokioIo::new(stream))
                }
            }))
            .await
            .unwrap();

        KeyValueDbClient::new(channel)
    }
}

#[tokio::test]
async fn test_kv_put_and_get() {
    let server = TestServer::new().await;
    let mut client = server.connect_kv().await;

    // Put a value
    let mut entries = HashMap::new();
    entries.insert("output".to_string(), b"cas_id_12345".to_vec());
    entries.insert("diagnostics".to_string(), b"diag_id_67890".to_vec());

    let put_response = client
        .put_value(PutValueRequest {
            key: b"action_fingerprint_abc".to_vec(),
            value: Some(Value { entries }),
        })
        .await
        .unwrap()
        .into_inner();

    assert!(put_response.error.is_none(), "Put should succeed");

    // Get the value back
    let get_response = client
        .get_value(GetValueRequest {
            key: b"action_fingerprint_abc".to_vec(),
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(get_response.outcome, KvGetOutcome::Success as i32);

    if let Some(cas_build_cache::proto::kv::get_value_response::Contents::Value(value)) =
        get_response.contents
    {
        assert_eq!(value.entries.len(), 2);
        assert_eq!(value.entries.get("output").unwrap(), b"cas_id_12345");
        assert_eq!(value.entries.get("diagnostics").unwrap(), b"diag_id_67890");
    } else {
        panic!("Expected value in response");
    }
}

#[tokio::test]
async fn test_kv_get_not_found() {
    let server = TestServer::new().await;
    let mut client = server.connect_kv().await;

    let get_response = client
        .get_value(GetValueRequest {
            key: b"nonexistent_key".to_vec(),
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(get_response.outcome, KvGetOutcome::KeyNotFound as i32);
}

#[tokio::test]
async fn test_kv_idempotent_put() {
    let server = TestServer::new().await;
    let mut client = server.connect_kv().await;

    let mut entries = HashMap::new();
    entries.insert("output".to_string(), b"id".to_vec());

    // First put
    let put1 = client
        .put_value(PutValueRequest {
            key: b"key".to_vec(),
            value: Some(Value {
                entries: entries.clone(),
            }),
        })
        .await
        .unwrap()
        .into_inner();

    assert!(put1.error.is_none());

    // Second put with same value - should succeed
    let put2 = client
        .put_value(PutValueRequest {
            key: b"key".to_vec(),
            value: Some(Value { entries }),
        })
        .await
        .unwrap()
        .into_inner();

    assert!(put2.error.is_none());
}

#[tokio::test]
async fn test_cas_save_and_load_blob() {
    let server = TestServer::new().await;
    let mut client = server.connect_cas().await;

    // Save a blob
    let data = b"Hello, World! This is test blob data.";
    let save_response = client
        .save(CasSaveRequest {
            data: Some(CasBlob {
                blob: Some(CasBytes {
                    contents: Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(
                        data.to_vec(),
                    )),
                }),
            }),
        })
        .await
        .unwrap()
        .into_inner();

    let cas_id = match save_response.contents {
        Some(cas_build_cache::proto::cas::cas_save_response::Contents::CasId(id)) => id,
        _ => panic!("Expected CasId in save response"),
    };

    // Load the blob back
    let load_response = client
        .load(CasLoadRequest {
            cas_id: Some(cas_id),
            write_to_disk: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(load_response.outcome, LoadOutcome::Success as i32);

    if let Some(cas_build_cache::proto::cas::cas_load_response::Contents::Data(blob)) =
        load_response.contents
    {
        if let Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(loaded_data)) =
            blob.blob.and_then(|b| b.contents)
        {
            assert_eq!(loaded_data, data);
        } else {
            panic!("Expected inline data in blob");
        }
    } else {
        panic!("Expected blob data in response");
    }
}

#[tokio::test]
async fn test_cas_load_not_found() {
    let server = TestServer::new().await;
    let mut client = server.connect_cas().await;

    let load_response = client
        .load(CasLoadRequest {
            cas_id: Some(cas_build_cache::proto::cas::CasDataId {
                id: vec![0u8; 32], // Non-existent ID
            }),
            write_to_disk: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(load_response.outcome, LoadOutcome::ObjectNotFound as i32);
}

#[tokio::test]
async fn test_cas_put_and_get_object_with_refs() {
    let server = TestServer::new().await;
    let mut client = server.connect_cas().await;

    // First save some blobs to use as references
    let ref_data1 = b"Reference blob 1";
    let save1 = client
        .save(CasSaveRequest {
            data: Some(CasBlob {
                blob: Some(CasBytes {
                    contents: Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(
                        ref_data1.to_vec(),
                    )),
                }),
            }),
        })
        .await
        .unwrap()
        .into_inner();

    let ref_id1 = match save1.contents {
        Some(cas_build_cache::proto::cas::cas_save_response::Contents::CasId(id)) => id,
        _ => panic!("Expected CasId"),
    };

    let ref_data2 = b"Reference blob 2";
    let save2 = client
        .save(CasSaveRequest {
            data: Some(CasBlob {
                blob: Some(CasBytes {
                    contents: Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(
                        ref_data2.to_vec(),
                    )),
                }),
            }),
        })
        .await
        .unwrap()
        .into_inner();

    let ref_id2 = match save2.contents {
        Some(cas_build_cache::proto::cas::cas_save_response::Contents::CasId(id)) => id,
        _ => panic!("Expected CasId"),
    };

    // Put an object with references
    let object_data = b"Object data that references other blobs";
    let put_response = client
        .put(CasPutRequest {
            data: Some(CasObject {
                blob: Some(CasBytes {
                    contents: Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(
                        object_data.to_vec(),
                    )),
                }),
                references: vec![ref_id1.clone(), ref_id2.clone()],
            }),
        })
        .await
        .unwrap()
        .into_inner();

    let obj_id = match put_response.contents {
        Some(cas_build_cache::proto::cas::cas_put_response::Contents::CasId(id)) => id,
        _ => panic!("Expected CasId in put response"),
    };

    // Get the object back
    let get_response = client
        .get(CasGetRequest {
            cas_id: Some(obj_id),
            write_to_disk: false,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(get_response.outcome, GetOutcome::Success as i32);

    if let Some(cas_build_cache::proto::cas::cas_get_response::Contents::Data(obj)) =
        get_response.contents
    {
        // Verify references
        assert_eq!(obj.references.len(), 2);
        assert_eq!(obj.references[0].id, ref_id1.id);
        assert_eq!(obj.references[1].id, ref_id2.id);

        // Verify data
        if let Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(data)) =
            obj.blob.and_then(|b| b.contents)
        {
            assert_eq!(data, object_data);
        } else {
            panic!("Expected inline data");
        }
    } else {
        panic!("Expected object in response");
    }
}

#[tokio::test]
async fn test_cas_save_idempotent() {
    let server = TestServer::new().await;
    let mut client = server.connect_cas().await;

    let data = b"Same data saved twice";

    // Save first time
    let save1 = client
        .save(CasSaveRequest {
            data: Some(CasBlob {
                blob: Some(CasBytes {
                    contents: Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(
                        data.to_vec(),
                    )),
                }),
            }),
        })
        .await
        .unwrap()
        .into_inner();

    let id1 = match save1.contents {
        Some(cas_build_cache::proto::cas::cas_save_response::Contents::CasId(id)) => id,
        _ => panic!("Expected CasId"),
    };

    // Save second time - should get same ID
    let save2 = client
        .save(CasSaveRequest {
            data: Some(CasBlob {
                blob: Some(CasBytes {
                    contents: Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(
                        data.to_vec(),
                    )),
                }),
            }),
        })
        .await
        .unwrap()
        .into_inner();

    let id2 = match save2.contents {
        Some(cas_build_cache::proto::cas::cas_save_response::Contents::CasId(id)) => id,
        _ => panic!("Expected CasId"),
    };

    assert_eq!(id1.id, id2.id, "Same content should produce same CAS ID");
}

#[tokio::test]
async fn test_cas_different_data_different_ids() {
    let server = TestServer::new().await;
    let mut client = server.connect_cas().await;

    let save1 = client
        .save(CasSaveRequest {
            data: Some(CasBlob {
                blob: Some(CasBytes {
                    contents: Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(
                        b"data 1".to_vec(),
                    )),
                }),
            }),
        })
        .await
        .unwrap()
        .into_inner();

    let id1 = match save1.contents {
        Some(cas_build_cache::proto::cas::cas_save_response::Contents::CasId(id)) => id,
        _ => panic!("Expected CasId"),
    };

    let save2 = client
        .save(CasSaveRequest {
            data: Some(CasBlob {
                blob: Some(CasBytes {
                    contents: Some(cas_build_cache::proto::cas::cas_bytes::Contents::Data(
                        b"data 2".to_vec(),
                    )),
                }),
            }),
        })
        .await
        .unwrap()
        .into_inner();

    let id2 = match save2.contents {
        Some(cas_build_cache::proto::cas::cas_save_response::Contents::CasId(id)) => id,
        _ => panic!("Expected CasId"),
    };

    assert_ne!(id1.id, id2.id, "Different content should produce different CAS IDs");
}
