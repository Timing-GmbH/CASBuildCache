//! KeyValueDB gRPC service implementation

use crate::error::Error;
use crate::proto::kv::{
    key_value_db_server::KeyValueDb, GetValueRequest, GetValueResponse, PutValueRequest,
    PutValueResponse, ResponseError, Value,
};
use crate::proto::kv::get_value_response::Outcome as GetOutcome;
use crate::storage::{KvStore, KvValue};
use std::sync::Arc;
use tonic::{Request, Response, Status};
use tracing::{debug, warn};

/// KeyValueDB gRPC service
pub struct KvService {
    store: Arc<dyn KvStore>,
}

impl KvService {
    /// Create a new KV service
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self { store }
    }

    /// Convert proto Value to storage KvValue
    fn proto_to_kv_value(value: &Value) -> KvValue {
        KvValue {
            entries: value.entries.clone(),
        }
    }

    /// Convert storage KvValue to proto Value
    fn kv_value_to_proto(value: &KvValue) -> Value {
        Value {
            entries: value.entries.clone(),
        }
    }
}

#[tonic::async_trait]
impl KeyValueDb for KvService {
    async fn get_value(
        &self,
        request: Request<GetValueRequest>,
    ) -> Result<Response<GetValueResponse>, Status> {
        let req = request.into_inner();
        let key = &req.key;

        debug!(
            "GetValue: key={} ({} bytes)",
            hex::encode(&key[..key.len().min(16)]),
            key.len()
        );

        match self.store.get(key).await {
            Ok(Some(value)) => {
                let total_bytes: usize = value.entries.values().map(|v| v.len()).sum();
                debug!("GetValue: hit, {} entries, {} bytes", value.entries.len(), total_bytes);
                Ok(Response::new(GetValueResponse {
                    outcome: GetOutcome::Success as i32,
                    contents: Some(crate::proto::kv::get_value_response::Contents::Value(
                        Self::kv_value_to_proto(&value),
                    )),
                }))
            }
            Ok(None) => {
                debug!("GetValue: miss");
                Ok(Response::new(GetValueResponse {
                    outcome: GetOutcome::KeyNotFound as i32,
                    contents: None,
                }))
            }
            Err(e) => {
                warn!("GetValue error: {}", e);
                Ok(Response::new(GetValueResponse {
                    outcome: GetOutcome::Error as i32,
                    contents: Some(crate::proto::kv::get_value_response::Contents::Error(
                        ResponseError {
                            description: e.to_string(),
                        },
                    )),
                }))
            }
        }
    }

    async fn put_value(
        &self,
        request: Request<PutValueRequest>,
    ) -> Result<Response<PutValueResponse>, Status> {
        let req = request.into_inner();
        let key = &req.key;
        let value = req.value.as_ref().ok_or_else(|| {
            Status::invalid_argument("missing value")
        })?;

        let total_bytes: usize = value.entries.values().map(|v| v.len()).sum();
        debug!(
            "PutValue: key={} ({} bytes), {} entries, {} bytes",
            hex::encode(&key[..key.len().min(16)]),
            key.len(),
            value.entries.len(),
            total_bytes
        );

        let kv_value = Self::proto_to_kv_value(value);

        match self.store.put(key, &kv_value, None).await {
            Ok(_) => {
                debug!("PutValue: success, {} entries, {} bytes", value.entries.len(), total_bytes);
                Ok(Response::new(PutValueResponse { error: None }))
            }
            Err(Error::KeyConflict) => {
                warn!("PutValue: key conflict (non-deterministic action detected)");
                Ok(Response::new(PutValueResponse {
                    error: Some(ResponseError {
                        description: "Key already exists with different value (possible non-deterministic build action)".to_string(),
                    }),
                }))
            }
            Err(e) => {
                warn!("PutValue error: {}", e);
                Ok(Response::new(PutValueResponse {
                    error: Some(ResponseError {
                        description: e.to_string(),
                    }),
                }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory::MemoryKvStore;
    use std::collections::HashMap;

    #[tokio::test]
    async fn test_put_and_get() {
        let store: Arc<dyn KvStore> = Arc::new(MemoryKvStore::new(false));
        let service = KvService::new(store);

        // Put
        let mut entries = HashMap::new();
        entries.insert("output".to_string(), b"cas_id_here".to_vec());

        let put_req = Request::new(PutValueRequest {
            key: b"action_key".to_vec(),
            value: Some(Value { entries }),
        });

        let put_resp = service.put_value(put_req).await.unwrap();
        assert!(put_resp.into_inner().error.is_none());

        // Get
        let get_req = Request::new(GetValueRequest {
            key: b"action_key".to_vec(),
        });

        let get_resp = service.get_value(get_req).await.unwrap().into_inner();
        assert_eq!(get_resp.outcome, GetOutcome::Success as i32);

        if let Some(crate::proto::kv::get_value_response::Contents::Value(value)) = get_resp.contents {
            assert_eq!(value.entries.get("output").unwrap(), b"cas_id_here");
        } else {
            panic!("Expected value in response");
        }
    }

    #[tokio::test]
    async fn test_get_not_found() {
        let store: Arc<dyn KvStore> = Arc::new(MemoryKvStore::new(false));
        let service = KvService::new(store);

        let get_req = Request::new(GetValueRequest {
            key: b"nonexistent".to_vec(),
        });

        let get_resp = service.get_value(get_req).await.unwrap().into_inner();
        assert_eq!(get_resp.outcome, GetOutcome::KeyNotFound as i32);
    }
}
