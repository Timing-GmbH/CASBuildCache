//! CASDBService gRPC service implementation

use crate::hash::CasId;
use crate::proto::cas::{
    casdb_service_server::CasdbService, CasBlob, CasBytes, CasDataId, CasGetRequest,
    CasGetResponse, CasLoadRequest, CasLoadResponse, CasObject, CasPutRequest, CasPutResponse,
    CasSaveRequest, CasSaveResponse, ResponseError,
};
use crate::proto::cas::cas_get_response::Outcome as GetOutcome;
use crate::proto::cas::cas_load_response::Outcome as LoadOutcome;
use crate::storage::{CasObject as StorageCasObject, CasStore};
use std::path::PathBuf;
use std::sync::Arc;
use tonic::{Request, Response, Status};
use tracing::{debug, warn};

/// CASDBService gRPC service
pub struct CasService {
    store: Arc<dyn CasStore>,
    export_dir: PathBuf,
    enable_write_to_disk: bool,
}

impl CasService {
    /// Create a new CAS service
    pub fn new(store: Arc<dyn CasStore>, export_dir: PathBuf, enable_write_to_disk: bool) -> Self {
        Self {
            store,
            export_dir,
            enable_write_to_disk,
        }
    }

    /// Extract bytes from CASBytes, reading from file if necessary
    async fn extract_bytes(cas_bytes: &CasBytes) -> Result<Vec<u8>, Status> {
        match &cas_bytes.contents {
            Some(crate::proto::cas::cas_bytes::Contents::Data(data)) => Ok(data.clone()),
            Some(crate::proto::cas::cas_bytes::Contents::FilePath(path)) => {
                tokio::fs::read(path)
                    .await
                    .map_err(|e| Status::internal(format!("Failed to read file {}: {}", path, e)))
            }
            None => Err(Status::invalid_argument("Empty CASBytes")),
        }
    }

    /// Create CASBytes with inline data
    fn bytes_inline(data: Vec<u8>) -> CasBytes {
        CasBytes {
            contents: Some(crate::proto::cas::cas_bytes::Contents::Data(data)),
        }
    }

    /// Create CASBytes with file path
    fn bytes_file_path(path: PathBuf) -> CasBytes {
        CasBytes {
            contents: Some(crate::proto::cas::cas_bytes::Contents::FilePath(
                path.to_string_lossy().to_string(),
            )),
        }
    }

    /// Convert proto CASDataID to internal CasId
    fn proto_to_cas_id(proto_id: &CasDataId) -> Result<CasId, Status> {
        CasId::from_bytes(&proto_id.id)
            .map_err(|e| Status::invalid_argument(format!("Invalid CAS ID: {}", e)))
    }

    /// Convert internal CasId to proto CASDataID
    fn cas_id_to_proto(id: &CasId) -> CasDataId {
        CasDataId {
            id: id.as_bytes().to_vec(),
        }
    }

    /// Convert proto references to internal CasId list
    fn proto_refs_to_cas_ids(refs: &[CasDataId]) -> Result<Vec<CasId>, Status> {
        refs.iter().map(Self::proto_to_cas_id).collect()
    }

    /// Convert internal CasId list to proto references
    fn cas_ids_to_proto_refs(ids: &[CasId]) -> Vec<CasDataId> {
        ids.iter().map(Self::cas_id_to_proto).collect()
    }
}

#[tonic::async_trait]
impl CasdbService for CasService {
    /// Store a CAS object (blob + references)
    async fn put(
        &self,
        request: Request<CasPutRequest>,
    ) -> Result<Response<CasPutResponse>, Status> {
        let req = request.into_inner();
        let cas_object = req
            .data
            .ok_or_else(|| Status::invalid_argument("missing data"))?;

        let blob = cas_object
            .blob
            .ok_or_else(|| Status::invalid_argument("missing blob"))?;

        let data = Self::extract_bytes(&blob).await?;
        let refs = Self::proto_refs_to_cas_ids(&cas_object.references)?;

        debug!(
            "Put: {} bytes, {} references",
            data.len(),
            refs.len()
        );

        let storage_object = StorageCasObject {
            data,
            references: refs,
        };

        let data_len = storage_object.data.len();
        let refs_len = storage_object.references.len();

        match self.store.put_object(&storage_object, None).await {
            Ok((id, _)) => {
                debug!("Put: success, id={}, {} bytes, {} refs", id, data_len, refs_len);
                Ok(Response::new(CasPutResponse {
                    contents: Some(crate::proto::cas::cas_put_response::Contents::CasId(
                        Self::cas_id_to_proto(&id),
                    )),
                }))
            }
            Err(e) => {
                warn!("Put error: {}", e);
                Ok(Response::new(CasPutResponse {
                    contents: Some(crate::proto::cas::cas_put_response::Contents::Error(
                        ResponseError {
                            description: e.to_string(),
                        },
                    )),
                }))
            }
        }
    }

    /// Get a CAS object by ID
    async fn get(
        &self,
        request: Request<CasGetRequest>,
    ) -> Result<Response<CasGetResponse>, Status> {
        let req = request.into_inner();
        let proto_id = req
            .cas_id
            .ok_or_else(|| Status::invalid_argument("missing cas_id"))?;
        let id = Self::proto_to_cas_id(&proto_id)?;
        let write_to_disk = req.write_to_disk && self.enable_write_to_disk;

        debug!("Get: id={}, write_to_disk={}", id, write_to_disk);

        if write_to_disk {
            match self.store.get_object_to_file(&id, &self.export_dir).await {
                Ok(Some((path, refs))) => {
                    let file_size = tokio::fs::metadata(&path).await.map(|m| m.len()).unwrap_or(0);
                    debug!("Get: hit (file), {} bytes, {} refs, path={:?}", file_size, refs.len(), path);
                    Ok(Response::new(CasGetResponse {
                        outcome: GetOutcome::Success as i32,
                        contents: Some(crate::proto::cas::cas_get_response::Contents::Data(
                            CasObject {
                                blob: Some(Self::bytes_file_path(path)),
                                references: Self::cas_ids_to_proto_refs(&refs),
                            },
                        )),
                    }))
                }
                Ok(None) => {
                    debug!("Get: miss");
                    Ok(Response::new(CasGetResponse {
                        outcome: GetOutcome::ObjectNotFound as i32,
                        contents: None,
                    }))
                }
                Err(e) => {
                    warn!("Get error: {}", e);
                    Ok(Response::new(CasGetResponse {
                        outcome: GetOutcome::Error as i32,
                        contents: Some(crate::proto::cas::cas_get_response::Contents::Error(
                            ResponseError {
                                description: e.to_string(),
                            },
                        )),
                    }))
                }
            }
        } else {
            match self.store.get_object(&id).await {
                Ok(Some(object)) => {
                    debug!("Get: hit (inline), {} bytes, {} refs", object.data.len(), object.references.len());
                    Ok(Response::new(CasGetResponse {
                        outcome: GetOutcome::Success as i32,
                        contents: Some(crate::proto::cas::cas_get_response::Contents::Data(
                            CasObject {
                                blob: Some(Self::bytes_inline(object.data)),
                                references: Self::cas_ids_to_proto_refs(&object.references),
                            },
                        )),
                    }))
                }
                Ok(None) => {
                    debug!("Get: miss");
                    Ok(Response::new(CasGetResponse {
                        outcome: GetOutcome::ObjectNotFound as i32,
                        contents: None,
                    }))
                }
                Err(e) => {
                    warn!("Get error: {}", e);
                    Ok(Response::new(CasGetResponse {
                        outcome: GetOutcome::Error as i32,
                        contents: Some(crate::proto::cas::cas_get_response::Contents::Error(
                            ResponseError {
                                description: e.to_string(),
                            },
                        )),
                    }))
                }
            }
        }
    }

    /// Save a CAS blob (no references)
    async fn save(
        &self,
        request: Request<CasSaveRequest>,
    ) -> Result<Response<CasSaveResponse>, Status> {
        let req = request.into_inner();
        let cas_blob = req
            .data
            .ok_or_else(|| Status::invalid_argument("missing data"))?;

        let blob = cas_blob
            .blob
            .ok_or_else(|| Status::invalid_argument("missing blob"))?;

        let data = Self::extract_bytes(&blob).await?;

        debug!("Save: {} bytes", data.len());

        match self.store.save_blob(&data, None).await {
            Ok((id, _)) => {
                debug!("Save: success, id={}", id);
                Ok(Response::new(CasSaveResponse {
                    contents: Some(crate::proto::cas::cas_save_response::Contents::CasId(
                        Self::cas_id_to_proto(&id),
                    )),
                }))
            }
            Err(e) => {
                warn!("Save error: {}", e);
                Ok(Response::new(CasSaveResponse {
                    contents: Some(crate::proto::cas::cas_save_response::Contents::Error(
                        ResponseError {
                            description: e.to_string(),
                        },
                    )),
                }))
            }
        }
    }

    /// Load a CAS blob by ID
    async fn load(
        &self,
        request: Request<CasLoadRequest>,
    ) -> Result<Response<CasLoadResponse>, Status> {
        let req = request.into_inner();
        let proto_id = req
            .cas_id
            .ok_or_else(|| Status::invalid_argument("missing cas_id"))?;
        let id = Self::proto_to_cas_id(&proto_id)?;
        let write_to_disk = req.write_to_disk && self.enable_write_to_disk;

        debug!("Load: id={}, write_to_disk={}", id, write_to_disk);

        if write_to_disk {
            match self.store.load_blob_to_file(&id, &self.export_dir).await {
                Ok(Some(path)) => {
                    let file_size = tokio::fs::metadata(&path).await.map(|m| m.len()).unwrap_or(0);
                    debug!("Load: hit (file), {} bytes, path={:?}", file_size, path);
                    Ok(Response::new(CasLoadResponse {
                        outcome: LoadOutcome::Success as i32,
                        contents: Some(crate::proto::cas::cas_load_response::Contents::Data(
                            CasBlob {
                                blob: Some(Self::bytes_file_path(path)),
                            },
                        )),
                    }))
                }
                Ok(None) => {
                    debug!("Load: miss");
                    Ok(Response::new(CasLoadResponse {
                        outcome: LoadOutcome::ObjectNotFound as i32,
                        contents: None,
                    }))
                }
                Err(e) => {
                    warn!("Load error: {}", e);
                    Ok(Response::new(CasLoadResponse {
                        outcome: LoadOutcome::Error as i32,
                        contents: Some(crate::proto::cas::cas_load_response::Contents::Error(
                            ResponseError {
                                description: e.to_string(),
                            },
                        )),
                    }))
                }
            }
        } else {
            match self.store.load_blob(&id).await {
                Ok(Some(data)) => {
                    debug!("Load: hit (inline), {} bytes", data.len());
                    Ok(Response::new(CasLoadResponse {
                        outcome: LoadOutcome::Success as i32,
                        contents: Some(crate::proto::cas::cas_load_response::Contents::Data(
                            CasBlob {
                                blob: Some(Self::bytes_inline(data)),
                            },
                        )),
                    }))
                }
                Ok(None) => {
                    debug!("Load: miss");
                    Ok(Response::new(CasLoadResponse {
                        outcome: LoadOutcome::ObjectNotFound as i32,
                        contents: None,
                    }))
                }
                Err(e) => {
                    warn!("Load error: {}", e);
                    Ok(Response::new(CasLoadResponse {
                        outcome: LoadOutcome::Error as i32,
                        contents: Some(crate::proto::cas::cas_load_response::Contents::Error(
                            ResponseError {
                                description: e.to_string(),
                            },
                        )),
                    }))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::memory::MemoryCasStore;
    use tempfile::TempDir;

    async fn create_test_service() -> (CasService, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let store: Arc<dyn CasStore> = Arc::new(MemoryCasStore::new(temp_dir.path().join("cas")));
        let service = CasService::new(
            store,
            temp_dir.path().join("exports"),
            true,
        );
        (service, temp_dir)
    }

    #[tokio::test]
    async fn test_save_and_load_blob() {
        let (service, _temp) = create_test_service().await;

        // Save
        let save_req = Request::new(CasSaveRequest {
            data: Some(CasBlob {
                blob: Some(CasBytes {
                    contents: Some(crate::proto::cas::cas_bytes::Contents::Data(
                        b"Hello, World!".to_vec(),
                    )),
                }),
            }),
        });

        let save_resp = service.save(save_req).await.unwrap().into_inner();
        let cas_id = match save_resp.contents {
            Some(crate::proto::cas::cas_save_response::Contents::CasId(id)) => id,
            _ => panic!("Expected CasId in response"),
        };

        // Load
        let load_req = Request::new(CasLoadRequest {
            cas_id: Some(cas_id),
            write_to_disk: false,
        });

        let load_resp = service.load(load_req).await.unwrap().into_inner();
        assert_eq!(load_resp.outcome, LoadOutcome::Success as i32);

        if let Some(crate::proto::cas::cas_load_response::Contents::Data(blob)) = load_resp.contents
        {
            if let Some(crate::proto::cas::cas_bytes::Contents::Data(data)) =
                blob.blob.and_then(|b| b.contents)
            {
                assert_eq!(data, b"Hello, World!");
            } else {
                panic!("Expected inline data");
            }
        } else {
            panic!("Expected blob in response");
        }
    }

    #[tokio::test]
    async fn test_put_and_get_object() {
        let (service, _temp) = create_test_service().await;

        // First save a blob to use as reference
        let save_req = Request::new(CasSaveRequest {
            data: Some(CasBlob {
                blob: Some(CasBytes {
                    contents: Some(crate::proto::cas::cas_bytes::Contents::Data(
                        b"reference data".to_vec(),
                    )),
                }),
            }),
        });

        let save_resp = service.save(save_req).await.unwrap().into_inner();
        let ref_id = match save_resp.contents {
            Some(crate::proto::cas::cas_save_response::Contents::CasId(id)) => id,
            _ => panic!("Expected CasId"),
        };

        // Put object with reference
        let put_req = Request::new(CasPutRequest {
            data: Some(CasObject {
                blob: Some(CasBytes {
                    contents: Some(crate::proto::cas::cas_bytes::Contents::Data(
                        b"object data".to_vec(),
                    )),
                }),
                references: vec![ref_id.clone()],
            }),
        });

        let put_resp = service.put(put_req).await.unwrap().into_inner();
        let obj_id = match put_resp.contents {
            Some(crate::proto::cas::cas_put_response::Contents::CasId(id)) => id,
            _ => panic!("Expected CasId"),
        };

        // Get object
        let get_req = Request::new(CasGetRequest {
            cas_id: Some(obj_id),
            write_to_disk: false,
        });

        let get_resp = service.get(get_req).await.unwrap().into_inner();
        assert_eq!(get_resp.outcome, GetOutcome::Success as i32);

        if let Some(crate::proto::cas::cas_get_response::Contents::Data(obj)) = get_resp.contents {
            assert_eq!(obj.references.len(), 1);
            if let Some(crate::proto::cas::cas_bytes::Contents::Data(data)) =
                obj.blob.and_then(|b| b.contents)
            {
                assert_eq!(data, b"object data");
            }
        } else {
            panic!("Expected object in response");
        }
    }

    #[tokio::test]
    async fn test_load_not_found() {
        let (service, _temp) = create_test_service().await;

        let load_req = Request::new(CasLoadRequest {
            cas_id: Some(CasDataId {
                id: vec![0u8; 32], // Invalid/nonexistent ID
            }),
            write_to_disk: false,
        });

        let load_resp = service.load(load_req).await.unwrap().into_inner();
        assert_eq!(load_resp.outcome, LoadOutcome::ObjectNotFound as i32);
    }
}
