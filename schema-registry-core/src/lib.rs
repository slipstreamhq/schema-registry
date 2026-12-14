//! Pure-Rust, runtime-agnostic Confluent / Redpanda / Apicurio Schema Registry
//! client and Avro / JSON Schema / Protobuf wire framing
//! (`#![forbid(unsafe_code)]`, zero async runtime, zero HTTP client lock-in).
//!
//! Implement [`SchemaRegistryHttpClient`] for any HTTP transport (Glommio
//! `io_uring`, Tokio/`reqwest`, blocking `ureq`, or a deterministic test mock)
//! to drive [`SchemaRegistryClient`].

#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::{BufMut as _, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use zeroize::Zeroize as _;

/// Confluent / Redpanda Schema Registry wire-format magic byte (`0x00`).
pub const SCHEMA_REGISTRY_MAGIC_BYTE: u8 = 0x00;

/// Default Schema Registry HTTP request timeout (10 seconds).
pub const DEFAULT_SCHEMA_REGISTRY_TIMEOUT: Duration = Duration::from_secs(10);

/// Default maximum Schema Registry HTTP response size (2 MiB).
pub const DEFAULT_SCHEMA_REGISTRY_MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

/// Default maximum cached schemas per client (`4096`).
pub const DEFAULT_SCHEMA_REGISTRY_CACHE_CAPACITY: usize = 4096;

/// Maximum Protobuf message index path depth accepted on wire decode.
const MAX_PROTOBUF_MESSAGE_INDEXES: usize = 64;

/// Content-Type header required by Confluent and Redpanda Schema Registries.
const SCHEMA_REGISTRY_CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";

/// Error returned by Schema Registry wire framing, configuration, or HTTP calls.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// Invalid configuration, wire header, or varint encoding.
    #[error("{0}")]
    Codec(String),
    /// Transport failure or non-2xx HTTP status from Schema Registry.
    #[error("{0}")]
    Http(String),
}

/// Convenience result alias for [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// HTTP method used by Schema Registry REST calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpMethod {
    /// HTTP `GET`.
    Get,
    /// HTTP `POST`.
    Post,
    /// HTTP `DELETE`.
    Delete,
}

/// Outbound Schema Registry HTTP request.
///
/// Zeroizes header values on drop and redacts them in [`fmt::Debug`].
pub struct RegistryHttpRequest {
    /// HTTP method.
    pub method: HttpMethod,
    /// Full request URL.
    pub url: String,
    /// Request headers `(lowercase_name, value)`.
    pub headers: Vec<(String, String)>,
    /// Optional JSON request body bytes.
    pub body: Option<Vec<u8>>,
    /// Per-request timeout.
    pub timeout: Duration,
    /// Maximum accepted HTTP response body size in bytes.
    pub max_response_bytes: usize,
}

impl fmt::Debug for RegistryHttpRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryHttpRequest")
            .field("method", &self.method)
            .field("url", &self.url)
            .field(
                "header_names",
                &self.headers.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            )
            .field("body_len", &self.body.as_ref().map(Vec::len))
            .field("timeout", &self.timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .finish()
    }
}

impl Drop for RegistryHttpRequest {
    fn drop(&mut self) {
        for (_, val) in &mut self.headers {
            val.zeroize();
        }
    }
}

/// Raw HTTP response returned by a [`SchemaRegistryHttpClient`].
#[derive(Clone)]
pub struct RegistryHttpResponse {
    /// HTTP status code.
    pub status: u16,
    /// Raw response body bytes.
    pub body: Vec<u8>,
}

impl fmt::Debug for RegistryHttpResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryHttpResponse")
            .field("status", &self.status)
            .field("body_len", &self.body.len())
            .finish()
    }
}

impl RegistryHttpResponse {
    /// Returns `true` when `status` is in `200..300`.
    #[must_use]
    pub const fn is_success(&self) -> bool {
        self.status >= 200 && self.status < 300
    }
}

/// Minimal runtime-agnostic HTTP transport trait for Schema Registry requests.
///
/// Implementations MUST disable automatic HTTP redirects and enforce
/// `req.timeout` and `req.max_response_bytes`. Imposes no `Send` bound so both
/// `!Send` Glommio `io_uring` and `Send` Tokio clients implement it cleanly;
/// when the concrete implementation returns `Send` futures, all
/// [`SchemaRegistryClient`] async methods preserve `Send` automatically.
pub trait SchemaRegistryHttpClient {
    /// Executes `req` and returns `(status, body)`.
    fn send(
        &self,
        req: RegistryHttpRequest,
    ) -> impl Future<Output = std::result::Result<RegistryHttpResponse, String>>;
}

/// Schema format registered in Schema Registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SchemaType {
    /// Apache Avro schema (default when omitted by Confluent Schema Registry).
    #[default]
    Avro,
    /// JSON Schema.
    Json,
    /// Protocol Buffers (`proto2` / `proto3`).
    Protobuf,
}

/// Named reference to another registered schema subject version.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SchemaReference {
    /// Logical import name used inside the referencing schema.
    pub name: String,
    /// Referenced Schema Registry subject.
    pub subject: String,
    /// Referenced schema version number.
    pub version: i32,
}

/// Subject naming strategy for Kafka keys and values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubjectNameStrategy {
    /// Default Confluent strategy: `"{topic}-key"` or `"{topic}-value"`.
    TopicName,
    /// Fully qualified record name independent of topic: `"{record_name}"`.
    RecordName(String),
    /// Scoped per topic and record type: `"{topic}-{record_name}"`.
    TopicRecordName(String),
}

impl SubjectNameStrategy {
    /// Computes the Schema Registry subject name for `topic` and `is_key`.
    #[must_use]
    pub fn subject_name(&self, topic: &str, is_key: bool) -> String {
        match self {
            Self::TopicName => {
                if is_key {
                    format!("{topic}-key")
                } else {
                    format!("{topic}-value")
                }
            }
            Self::RecordName(record) => record.clone(),
            Self::TopicRecordName(record) => format!("{topic}-{record}"),
        }
    }
}

/// Authentication method for contacting Schema Registry.
#[derive(Clone, Default)]
pub enum SchemaRegistryAuth {
    /// No HTTP authentication.
    #[default]
    None,
    /// HTTP Basic authentication (e.g. Confluent Cloud API key/secret).
    Basic {
        /// Username / API key.
        username: String,
        /// Password / API secret (zeroized on drop).
        password: String,
    },
    /// HTTP `Authorization: Bearer <token>` authentication (zeroized on drop).
    Bearer(String),
}

impl Drop for SchemaRegistryAuth {
    fn drop(&mut self) {
        match self {
            Self::Basic { password, .. } => password.zeroize(),
            Self::Bearer(tok) => tok.zeroize(),
            Self::None => {}
        }
    }
}

impl fmt::Debug for SchemaRegistryAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Basic { username, .. } => f
                .debug_struct("Basic")
                .field("username", username)
                .field("password", &"<redacted>")
                .finish(),
            Self::Bearer(_) => f.debug_tuple("Bearer").field(&"<redacted>").finish(),
        }
    }
}

/// Configuration for [`SchemaRegistryClient`].
#[derive(Clone, Debug)]
pub struct SchemaRegistryConfig {
    base_url: String,
    auth: SchemaRegistryAuth,
    request_timeout: Duration,
    max_response_bytes: usize,
    cache_capacity: usize,
    ca_pem: Option<Vec<u8>>,
}

impl SchemaRegistryConfig {
    /// Creates a configuration targeting `base_url` (e.g. `"http://127.0.0.1:8081"` or
    /// `"https://psrc-xxxx.us-east-2.aws.confluent.cloud"`).
    #[must_use]
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            auth: SchemaRegistryAuth::None,
            request_timeout: DEFAULT_SCHEMA_REGISTRY_TIMEOUT,
            max_response_bytes: DEFAULT_SCHEMA_REGISTRY_MAX_RESPONSE_BYTES,
            cache_capacity: DEFAULT_SCHEMA_REGISTRY_CACHE_CAPACITY,
            ca_pem: None,
        }
    }

    /// Configures HTTP Basic authentication (zeroized on drop, redacted in `Debug`).
    #[must_use]
    pub fn with_basic_auth(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.auth = SchemaRegistryAuth::Basic {
            username: username.into(),
            password: password.into(),
        };
        self
    }

    /// Configures HTTP Bearer token authentication (zeroized on drop).
    #[must_use]
    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        self.auth = SchemaRegistryAuth::Bearer(token.into());
        self
    }

    /// Sets the per-request HTTP timeout.
    #[must_use]
    pub const fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Caps the maximum accepted HTTP response body size.
    #[must_use]
    pub fn with_max_response_bytes(mut self, max_bytes: usize) -> Self {
        self.max_response_bytes = max_bytes.max(1024);
        self
    }

    /// Sets the maximum number of schemas retained in the local cache.
    #[must_use]
    pub fn with_cache_capacity(mut self, capacity: usize) -> Self {
        self.cache_capacity = capacity.max(1);
        self
    }

    /// Supplies a custom PEM-encoded root CA bundle for private/test HTTPS registries.
    #[must_use]
    pub fn with_ca_pem(mut self, pem: Vec<u8>) -> Self {
        self.ca_pem = Some(pem);
        self
    }

    /// Configured per-request HTTP timeout.
    #[must_use]
    pub const fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// Configured maximum response body size in bytes.
    #[must_use]
    pub const fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }

    /// Optional custom PEM root CA bundle.
    #[must_use]
    pub fn ca_pem(&self) -> Option<&[u8]> {
        self.ca_pem.as_deref()
    }

    /// Validates `base_url` scheme (`http://` or `https://`).
    ///
    /// # Errors
    /// Returns [`Error::Codec`] if `base_url` does not start with `http://` or `https://`.
    pub fn validate(&self) -> Result<()> {
        let lower = self.base_url.to_ascii_lowercase();
        if !lower.starts_with("http://") && !lower.starts_with("https://") {
            return Err(Error::Codec(String::from(
                "Schema Registry base_url must start with http:// or https://",
            )));
        }
        Ok(())
    }
}

/// Schema body returned by `GET /schemas/ids/{id}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedSchema {
    /// Raw schema definition string (Avro JSON, JSON Schema, or `.proto` source).
    pub schema: String,
    /// Schema format (`Avro`, `Json`, or `Protobuf`).
    pub schema_type: SchemaType,
    /// Optional schema references.
    pub references: Vec<SchemaReference>,
}

/// Versioned schema metadata returned by `GET /subjects/{subject}/versions/{ver}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredSchema {
    /// Global numeric schema ID encoded in the 5-byte Kafka wire header.
    pub id: u32,
    /// Subject name.
    pub subject: String,
    /// Monotonic version number within `subject`.
    pub version: i32,
    /// Schema format.
    pub schema_type: SchemaType,
    /// Raw schema text.
    pub schema: String,
    /// Schema references.
    pub references: Vec<SchemaReference>,
}

#[derive(Serialize)]
struct RegisterRequest<'a> {
    schema: &'a str,
    #[serde(rename = "schemaType", skip_serializing_if = "is_avro")]
    schema_type: SchemaType,
    #[serde(skip_serializing_if = "<[SchemaReference]>::is_empty")]
    references: &'a [SchemaReference],
}

fn is_avro(st: &SchemaType) -> bool {
    *st == SchemaType::Avro
}

#[derive(Deserialize)]
struct RegisterResponse {
    id: u32,
}

#[derive(Deserialize)]
struct SchemaByIdResponse {
    schema: String,
    #[serde(rename = "schemaType", default)]
    schema_type: SchemaType,
    #[serde(default)]
    references: Vec<SchemaReference>,
}

#[derive(Deserialize)]
struct SubjectVersionResponse {
    id: u32,
    subject: String,
    version: i32,
    schema: String,
    #[serde(rename = "schemaType", default)]
    schema_type: SchemaType,
    #[serde(default)]
    references: Vec<SchemaReference>,
}

#[derive(Deserialize)]
struct CompatibilityResponse {
    is_compatible: bool,
}

#[derive(Hash, PartialEq, Eq, Clone)]
struct RegistrationKey {
    subject: String,
    schema_type: SchemaType,
    schema: String,
    references: Vec<SchemaReference>,
}

struct BoundedRegistryCache {
    capacity: usize,
    by_id: HashMap<u32, CachedSchema>,
    by_id_order: VecDeque<u32>,
    by_reg: HashMap<RegistrationKey, u32>,
    by_reg_order: VecDeque<RegistrationKey>,
}

impl BoundedRegistryCache {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            by_id: HashMap::new(),
            by_id_order: VecDeque::new(),
            by_reg: HashMap::new(),
            by_reg_order: VecDeque::new(),
        }
    }

    fn insert_id(&mut self, id: u32, schema: CachedSchema) {
        if let std::collections::hash_map::Entry::Occupied(mut e) = self.by_id.entry(id) {
            e.insert(schema);
            return;
        }
        while self.by_id.len() >= self.capacity {
            if let Some(old) = self.by_id_order.pop_front() {
                self.by_id.remove(&old);
            } else {
                break;
            }
        }
        self.by_id_order.push_back(id);
        self.by_id.insert(id, schema);
    }

    fn insert_reg(&mut self, key: RegistrationKey, id: u32) {
        if let std::collections::hash_map::Entry::Occupied(mut e) = self.by_reg.entry(key.clone()) {
            e.insert(id);
            return;
        }
        while self.by_reg.len() >= self.capacity {
            if let Some(old) = self.by_reg_order.pop_front() {
                self.by_reg.remove(&old);
            } else {
                break;
            }
        }
        self.by_reg_order.push_back(key.clone());
        self.by_reg.insert(key, id);
    }
}

/// Runtime-agnostic Confluent / Redpanda Schema Registry REST client with
/// bounded bidirectional caching, parameterized over [`SchemaRegistryHttpClient`].
#[derive(Clone)]
pub struct SchemaRegistryClient<H> {
    config: Arc<SchemaRegistryConfig>,
    base_url_trimmed: Arc<String>,
    http: H,
    cache: Arc<RwLock<BoundedRegistryCache>>,
}

impl<H> fmt::Debug for SchemaRegistryClient<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cached_ids = self.cache.read().map(|c| c.by_id.len()).unwrap_or(0);
        f.debug_struct("SchemaRegistryClient")
            .field("config", &self.config)
            .field("cached_ids", &cached_ids)
            .finish_non_exhaustive()
    }
}

impl<H: SchemaRegistryHttpClient> SchemaRegistryClient<H> {
    /// Constructs a [`SchemaRegistryClient`] backed by `http`.
    ///
    /// # Errors
    /// Returns [`Error::Codec`] if `config` validation fails.
    pub fn with_client(config: SchemaRegistryConfig, http: H) -> Result<Self> {
        config.validate()?;
        let base_url_trimmed = Arc::new(config.base_url.trim_end_matches('/').to_owned());
        let cap = config.cache_capacity;
        Ok(Self {
            config: Arc::new(config),
            base_url_trimmed,
            http,
            cache: Arc::new(RwLock::new(BoundedRegistryCache::new(cap))),
        })
    }

    /// Registers `schema` under `subject` (idempotent on Schema Registry) and
    /// returns its global `u32` schema ID. Cached locally on hit.
    ///
    /// # Errors
    /// Returns [`Error`] if the registry rejects the schema or HTTP fails.
    pub async fn register_schema(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
    ) -> Result<u32> {
        let reg_key = RegistrationKey {
            subject: subject.to_owned(),
            schema_type,
            schema: schema.to_owned(),
            references: references.to_vec(),
        };
        if let Ok(guard) = self.cache.read() {
            if let Some(&cached_id) = guard.by_reg.get(&reg_key) {
                return Ok(cached_id);
            }
        }

        let url = format!(
            "{}/subjects/{}/versions",
            self.base_url_trimmed,
            percent_encode_segment(subject)
        );
        let body = serde_json::to_vec(&RegisterRequest {
            schema,
            schema_type,
            references,
        })
        .map_err(|e| Error::Codec(format!("serialize register schema body: {e}")))?;

        let resp = self
            .send(HttpMethod::Post, url, true, Some(body))
            .await
            .map_err(|e| Error::Http(format!("Schema Registry register_schema failed: {e}")))?;
        if !resp.is_success() {
            let txt = String::from_utf8_lossy(&resp.body);
            return Err(Error::Http(format!(
                "Schema Registry register_schema({subject}) HTTP {}: {}",
                resp.status,
                truncate_snippet(&txt)
            )));
        }
        let parsed: RegisterResponse = serde_json::from_slice(&resp.body)
            .map_err(|e| Error::Codec(format!("decode register_schema JSON: {e}")))?;

        if let Ok(mut cache) = self.cache.write() {
            cache.insert_reg(reg_key, parsed.id);
            cache.insert_id(
                parsed.id,
                CachedSchema {
                    schema: schema.to_owned(),
                    schema_type,
                    references: references.to_vec(),
                },
            );
        }
        Ok(parsed.id)
    }

    /// Fetches a schema by global `id` (`GET /schemas/ids/{id}`), returning a
    /// cached copy immediately if already known.
    ///
    /// # Errors
    /// Returns [`Error`] if the ID is unknown (`404`) or HTTP fails.
    pub async fn get_schema_by_id(&self, id: u32) -> Result<CachedSchema> {
        if let Ok(guard) = self.cache.read() {
            if let Some(cached) = guard.by_id.get(&id).cloned() {
                return Ok(cached);
            }
        }

        let url = format!("{}/schemas/ids/{id}", self.base_url_trimmed);
        let resp = self
            .send(HttpMethod::Get, url, false, None)
            .await
            .map_err(|e| Error::Http(format!("Schema Registry get_schema_by_id({id}) failed: {e}")))?;
        if !resp.is_success() {
            let txt = String::from_utf8_lossy(&resp.body);
            return Err(Error::Http(format!(
                "Schema Registry get_schema_by_id({id}) HTTP {}: {}",
                resp.status,
                truncate_snippet(&txt)
            )));
        }
        let parsed: SchemaByIdResponse = serde_json::from_slice(&resp.body)
            .map_err(|e| Error::Codec(format!("decode get_schema_by_id JSON: {e}")))?;
        let cached = CachedSchema {
            schema: parsed.schema,
            schema_type: parsed.schema_type,
            references: parsed.references,
        };
        if let Ok(mut cache) = self.cache.write() {
            cache.insert_id(id, cached.clone());
        }
        Ok(cached)
    }

    /// Fetches the latest registered version for `subject`
    /// (`GET /subjects/{subject}/versions/latest`).
    ///
    /// # Errors
    /// Returns [`Error`] if `subject` does not exist or HTTP fails.
    pub async fn get_latest_version(&self, subject: &str) -> Result<RegisteredSchema> {
        let url = format!(
            "{}/subjects/{}/versions/latest",
            self.base_url_trimmed,
            percent_encode_segment(subject)
        );
        let resp = self
            .send(HttpMethod::Get, url, false, None)
            .await
            .map_err(|e| Error::Http(format!("Schema Registry get_latest_version failed: {e}")))?;
        if !resp.is_success() {
            let txt = String::from_utf8_lossy(&resp.body);
            return Err(Error::Http(format!(
                "Schema Registry get_latest_version({subject}) HTTP {}: {}",
                resp.status,
                truncate_snippet(&txt)
            )));
        }
        let parsed: SubjectVersionResponse = serde_json::from_slice(&resp.body)
            .map_err(|e| Error::Codec(format!("decode get_latest_version JSON: {e}")))?;
        if let Ok(mut cache) = self.cache.write() {
            cache.insert_id(
                parsed.id,
                CachedSchema {
                    schema: parsed.schema.clone(),
                    schema_type: parsed.schema_type,
                    references: parsed.references.clone(),
                },
            );
        }
        Ok(RegisteredSchema {
            id: parsed.id,
            subject: parsed.subject,
            version: parsed.version,
            schema_type: parsed.schema_type,
            schema: parsed.schema,
            references: parsed.references,
        })
    }

    /// Checks whether `schema` is compatible with the latest registered version
    /// of `subject` (`POST /compatibility/subjects/{subject}/versions/latest`).
    ///
    /// # Errors
    /// Returns [`Error`] if the registry call fails.
    pub async fn check_compatibility(
        &self,
        subject: &str,
        schema: &str,
        schema_type: SchemaType,
        references: &[SchemaReference],
    ) -> Result<bool> {
        let url = format!(
            "{}/compatibility/subjects/{}/versions/latest",
            self.base_url_trimmed,
            percent_encode_segment(subject)
        );
        let body = serde_json::to_vec(&RegisterRequest {
            schema,
            schema_type,
            references,
        })
        .map_err(|e| Error::Codec(format!("serialize compatibility body: {e}")))?;

        let resp = self
            .send(HttpMethod::Post, url, true, Some(body))
            .await
            .map_err(|e| Error::Http(format!("Schema Registry check_compatibility failed: {e}")))?;
        if !resp.is_success() {
            let txt = String::from_utf8_lossy(&resp.body);
            return Err(Error::Http(format!(
                "Schema Registry check_compatibility({subject}) HTTP {}: {}",
                resp.status,
                truncate_snippet(&txt)
            )));
        }
        let parsed: CompatibilityResponse = serde_json::from_slice(&resp.body)
            .map_err(|e| Error::Codec(format!("decode check_compatibility JSON: {e}")))?;
        Ok(parsed.is_compatible)
    }

    /// Lists all active subjects (`GET /subjects`).
    ///
    /// # Errors
    /// Returns [`Error`] if the registry call fails.
    pub async fn list_subjects(&self) -> Result<Vec<String>> {
        let url = format!("{}/subjects", self.base_url_trimmed);
        let resp = self
            .send(HttpMethod::Get, url, false, None)
            .await
            .map_err(|e| Error::Http(format!("Schema Registry list_subjects failed: {e}")))?;
        if !resp.is_success() {
            let txt = String::from_utf8_lossy(&resp.body);
            return Err(Error::Http(format!(
                "Schema Registry list_subjects HTTP {}: {}",
                resp.status,
                truncate_snippet(&txt)
            )));
        }
        serde_json::from_slice(&resp.body)
            .map_err(|e| Error::Codec(format!("decode list_subjects JSON: {e}")))
    }

    /// Soft- or hard-deletes `subject` (`DELETE /subjects/{subject}?permanent={bool}`)
    /// and evicts matching registration cache entries.
    ///
    /// # Errors
    /// Returns [`Error`] if the registry call fails.
    pub async fn delete_subject(&self, subject: &str, permanent: bool) -> Result<Vec<i32>> {
        let url = format!(
            "{}/subjects/{}?permanent={permanent}",
            self.base_url_trimmed,
            percent_encode_segment(subject)
        );
        let resp = self
            .send(HttpMethod::Delete, url, false, None)
            .await
            .map_err(|e| Error::Http(format!("Schema Registry delete_subject failed: {e}")))?;
        if !resp.is_success() {
            let txt = String::from_utf8_lossy(&resp.body);
            return Err(Error::Http(format!(
                "Schema Registry delete_subject({subject}) HTTP {}: {}",
                resp.status,
                truncate_snippet(&txt)
            )));
        }
        let versions: Vec<i32> = serde_json::from_slice(&resp.body)
            .map_err(|e| Error::Codec(format!("decode delete_subject JSON: {e}")))?;
        if let Ok(mut cache) = self.cache.write() {
            cache.by_reg.retain(|k, _| k.subject != subject);
            cache.by_reg_order.retain(|k| k.subject != subject);
        }
        Ok(versions)
    }

    /// Registers (or looks up cached) `schema` under `subject` and prepends the
    /// Confluent 5-byte wire header (`0x00 || u32_be(id)`) to `payload`.
    ///
    /// # Errors
    /// Returns [`Error`] if registration fails.
    pub async fn encode_record(
        &self,
        subject: &str,
        schema_type: SchemaType,
        schema: &str,
        payload: &[u8],
    ) -> Result<Bytes> {
        let id = self.register_schema(subject, schema, schema_type, &[]).await?;
        Ok(encode_wire_payload(id, payload))
    }

    /// Parses the Confluent 5-byte wire header from `wire_bytes`, resolves the
    /// schema ID (using the local cache on hit), and returns
    /// `(schema_id, schema, raw_payload)`.
    ///
    /// # Errors
    /// Returns [`Error`] if the wire header is malformed or schema lookup fails.
    pub async fn decode_record<'a>(
        &self,
        wire_bytes: &'a [u8],
    ) -> Result<(u32, CachedSchema, &'a [u8])> {
        let (id, payload) = decode_wire_payload(wire_bytes)?;
        let schema = self.get_schema_by_id(id).await?;
        Ok((id, schema, payload))
    }

    async fn send(
        &self,
        method: HttpMethod,
        url: String,
        with_content_type: bool,
        body: Option<Vec<u8>>,
    ) -> std::result::Result<RegistryHttpResponse, String> {
        let mut headers = vec![(
            String::from("accept"),
            String::from(SCHEMA_REGISTRY_CONTENT_TYPE),
        )];
        if with_content_type {
            headers.push((
                String::from("content-type"),
                String::from(SCHEMA_REGISTRY_CONTENT_TYPE),
            ));
        }
        match &self.config.auth {
            SchemaRegistryAuth::None => {}
            SchemaRegistryAuth::Basic { username, password } => {
                let mut raw = format!("{username}:{password}");
                let encoded = base64_standard(raw.as_bytes());
                raw.zeroize();
                headers.push((String::from("authorization"), format!("Basic {encoded}")));
            }
            SchemaRegistryAuth::Bearer(tok) => {
                headers.push((String::from("authorization"), format!("Bearer {tok}")));
            }
        }
        self.http
            .send(RegistryHttpRequest {
                method,
                url,
                headers,
                body,
                timeout: self.config.request_timeout,
                max_response_bytes: self.config.max_response_bytes,
            })
            .await
    }
}

/// Frames `payload` with the standard Confluent / Redpanda 5-byte wire header:
/// `0x00 || schema_id.to_be_bytes() || payload`.
#[must_use]
pub fn encode_wire_payload(schema_id: u32, payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(5 + payload.len());
    out.put_u8(SCHEMA_REGISTRY_MAGIC_BYTE);
    out.put_u32(schema_id);
    out.put_slice(payload);
    out.freeze()
}

/// Validates and strips the Confluent / Redpanda 5-byte wire header, returning
/// `(schema_id, payload)`.
///
/// # Errors
/// Returns [`Error::Codec`] if `bytes.len() < 5` or the magic byte is not `0x00`.
pub fn decode_wire_payload(bytes: &[u8]) -> Result<(u32, &[u8])> {
    if bytes.len() < 5 {
        return Err(Error::Codec(format!(
            "Schema Registry wire frame too short ({} bytes, need >= 5)",
            bytes.len()
        )));
    }
    if bytes[0] != SCHEMA_REGISTRY_MAGIC_BYTE {
        return Err(Error::Codec(format!(
            "Schema Registry invalid magic byte 0x{:02x} (expected 0x00)",
            bytes[0]
        )));
    }
    let id = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
    Ok((id, &bytes[5..]))
}

/// Frames a Protobuf payload using the Confluent Protobuf wire format:
/// `0x00 || u32_be(schema_id) || zigzag_varint_message_indexes || payload`.
///
/// Uses Confluent's compact single-byte `0x00` encoding when `message_indexes`
/// is empty or `[0]` (the first message in the `.proto` file).
#[must_use]
pub fn encode_protobuf_wire(schema_id: u32, message_indexes: &[i32], payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(16 + payload.len());
    out.put_u8(SCHEMA_REGISTRY_MAGIC_BYTE);
    out.put_u32(schema_id);
    if message_indexes.is_empty() || message_indexes == [0] {
        out.put_u8(0);
    } else {
        write_zigzag_varint(&mut out, message_indexes.len() as i64);
        for &idx in message_indexes {
            write_zigzag_varint(&mut out, i64::from(idx));
        }
    }
    out.put_slice(payload);
    out.freeze()
}

/// Decodes a Confluent Protobuf wire frame into `(schema_id, message_indexes, payload)`.
///
/// # Errors
/// Returns [`Error::Codec`] if the magic header, zigzag varint array, or index
/// count is malformed or exceeds 64 entries.
pub fn decode_protobuf_wire(bytes: &[u8]) -> Result<(u32, Vec<i32>, &[u8])> {
    let (id, mut rest) = decode_wire_payload(bytes)?;
    let count = read_zigzag_varint(&mut rest)?;
    if count == 0 {
        return Ok((id, vec![0], rest));
    }
    let count_usize = usize::try_from(count).map_err(|_| {
        Error::Codec(format!(
            "negative Protobuf message index array length {count}"
        ))
    })?;
    if count_usize > MAX_PROTOBUF_MESSAGE_INDEXES {
        return Err(Error::Codec(format!(
            "Protobuf message index array length {count_usize} exceeds limit {MAX_PROTOBUF_MESSAGE_INDEXES}"
        )));
    }
    let mut indexes = Vec::with_capacity(count_usize);
    for _ in 0..count_usize {
        let v = read_zigzag_varint(&mut rest)?;
        let idx =
            i32::try_from(v).map_err(|_| Error::Codec(format!("Protobuf message index {v} overflows i32")))?;
        indexes.push(idx);
    }
    Ok((id, indexes, rest))
}

fn write_zigzag_varint(out: &mut BytesMut, val: i64) {
    let mut u = ((val << 1) ^ (val >> 63)) as u64;
    loop {
        let byte = (u & 0x7F) as u8;
        u >>= 7;
        if u == 0 {
            out.put_u8(byte);
            break;
        }
        out.put_u8(byte | 0x80);
    }
}

fn read_zigzag_varint(input: &mut &[u8]) -> Result<i64> {
    let mut raw = 0u64;
    let mut shift = 0u32;
    while let Some((&b, tail)) = input.split_first() {
        *input = tail;
        if shift >= 64 {
            return Err(Error::Codec(String::from("Schema Registry varint overflow")));
        }
        raw |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            let signed = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
            return Ok(signed);
        }
        shift += 7;
    }
    Err(Error::Codec(String::from(
        "truncated varint in Schema Registry Protobuf wire header",
    )))
}

fn percent_encode_segment(segment: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0F) as usize] as char);
        }
    }
    out
}

fn base64_standard(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn truncate_snippet(s: &str) -> String {
    s.chars().take(256).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Clone)]
    struct MockHttp<F>(Arc<F>);

    impl<F> SchemaRegistryHttpClient for MockHttp<F>
    where
        F: Fn(RegistryHttpRequest) -> std::result::Result<RegistryHttpResponse, String>,
    {
        async fn send(
            &self,
            req: RegistryHttpRequest,
        ) -> std::result::Result<RegistryHttpResponse, String> {
            (self.0)(req)
        }
    }

    #[test]
    fn wire_framing_protobuf_indexes_and_fuzz_never_panic() {
        let frame = encode_wire_payload(42, b"hello");
        assert_eq!(&frame[..5], &[0x00, 0x00, 0x00, 0x00, 42]);
        assert_eq!(decode_wire_payload(&frame).unwrap(), (42, &b"hello"[..]));
        assert!(decode_wire_payload(&[0x01, 0, 0, 0, 1]).is_err());
        assert!(decode_wire_payload(&[0x00, 0, 0]).is_err());

        let pb_default = encode_protobuf_wire(7, &[0], b"abc");
        assert_eq!(pb_default.as_ref(), &[0, 0, 0, 0, 7, 0, b'a', b'b', b'c']);
        assert_eq!(
            decode_protobuf_wire(&pb_default).unwrap(),
            (7, vec![0], &b"abc"[..])
        );

        let pb_nested = encode_protobuf_wire(9, &[1, 3, 2], b"xyz");
        assert_eq!(
            decode_protobuf_wire(&pb_nested).unwrap(),
            (9, vec![1, 3, 2], &b"xyz"[..])
        );

        assert_eq!(
            SubjectNameStrategy::TopicName.subject_name("orders", false),
            "orders-value"
        );
        assert_eq!(
            SubjectNameStrategy::TopicName.subject_name("orders", true),
            "orders-key"
        );
        assert_eq!(
            percent_encode_segment("../a/b?c=1#d"),
            "..%2Fa%2Fb%3Fc%3D1%23d"
        );

        let cfg = SchemaRegistryConfig::new("https://sr.example.com")
            .with_basic_auth("key1", "secret-sr-pass");
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("secret-sr-pass"));
        assert!(dbg.contains("redacted"));

        let mut state: u64 = 0x1234_5678_9ABC_DEF0;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..10_000 {
            let len = (next() as usize) % 64;
            let mut buf = vec![0u8; len];
            for b in &mut buf {
                *b = (next() & 0xFF) as u8;
            }
            if len >= 5 {
                buf[0] = 0x00;
            }
            let _ = decode_wire_payload(&buf);
            let _ = decode_protobuf_wire(&buf);
        }
    }

    #[test]
    fn rest_client_caches_checks_compatibility_and_deletes() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&calls);

        let http = MockHttp(Arc::new(move |req: RegistryHttpRequest| {
            calls_cb.fetch_add(1, Ordering::SeqCst);
            let path = req
                .url
                .strip_prefix("http://127.0.0.1:8081")
                .unwrap_or(&req.url)
                .split('?')
                .next()
                .unwrap_or("");
            let (status, body) = match (req.method, path) {
                (HttpMethod::Post, "/subjects/orders-value/versions") => {
                    (200, r#"{"id":101}"#)
                }
                (HttpMethod::Get, "/schemas/ids/101") => {
                    (200, r#"{"schema":"{\"type\":\"object\"}","schemaType":"JSON"}"#)
                }
                (HttpMethod::Post, "/compatibility/subjects/orders-value/versions/latest") => {
                    (200, r#"{"is_compatible":true}"#)
                }
                (HttpMethod::Get, "/subjects") => (200, r#"["orders-value"]"#),
                (HttpMethod::Delete, "/subjects/orders-value") => (200, r#"[1]"#),
                _ => (404, r#"{"error_code":40401}"#),
            };
            Ok(RegistryHttpResponse {
                status,
                body: body.as_bytes().to_vec(),
            })
        }));

        let sr = SchemaRegistryClient::with_client(
            SchemaRegistryConfig::new("http://127.0.0.1:8081"),
            http,
        )
        .expect("sr client");

        futures_lite::future::block_on(async {
            let wire = sr
                .encode_record(
                    "orders-value",
                    SchemaType::Json,
                    r#"{"type":"object"}"#,
                    br#"{"id":1}"#,
                )
                .await
                .expect("encode_record");
            assert_eq!(calls.load(Ordering::SeqCst), 1);

            let (id, schema, payload) = sr.decode_record(&wire).await.expect("decode cached");
            assert_eq!(id, 101);
            assert_eq!(schema.schema_type, SchemaType::Json);
            assert_eq!(payload, br#"{"id":1}"#);
            assert_eq!(calls.load(Ordering::SeqCst), 1);

            assert!(
                sr.check_compatibility(
                    "orders-value",
                    r#"{"type":"object"}"#,
                    SchemaType::Json,
                    &[]
                )
                .await
                .expect("compatibility")
            );
            assert_eq!(
                sr.list_subjects().await.expect("subjects"),
                vec!["orders-value"]
            );
            assert_eq!(
                sr.delete_subject("orders-value", false)
                    .await
                    .expect("delete"),
                vec![1]
            );
        });
    }

    #[test]
    fn client_futures_preserve_send_when_http_is_send() {
        struct SendHttp;
        impl SchemaRegistryHttpClient for SendHttp {
            async fn send(
                &self,
                _req: RegistryHttpRequest,
            ) -> std::result::Result<RegistryHttpResponse, String> {
                Err(String::from("unused"))
            }
        }
        fn assert_send<F: Future + Send>(_: &F) {}
        let sr = SchemaRegistryClient::with_client(
            SchemaRegistryConfig::new("http://127.0.0.1:8081"),
            SendHttp,
        )
        .unwrap();
        let fut = sr.get_schema_by_id(1);
        assert_send(&fut);
    }
}
