//! External objects: values kept in an external store, and checkpointed as small refs.
//!
//! A workflow that passes a large value between steps, or to another workflow, checkpoints the
//! whole value each time. Storing it in an [`ExternalStore`] instead checkpoints only an
//! [`ExternalObjectRef`] to it, which a step loads the value back from.
//!
//! | | inside a workflow | outside |
//! |---|---|---|
//! | [`store_external_object`] | free function | [`DBOS::store_external_object`], [`Client::store_external_object`](crate::Client::store_external_object) |
//! | [`load_external_object`] | free function, in a step | [`DBOS::load_external_object`], [`Client::load_external_object`](crate::Client::load_external_object) |
//!
//! **Each object is owned by a workflow**, the calling one unless the call names another, and
//! retention deletes it once its owner is gone. A store is a step of the calling workflow, whose
//! ref is its recorded output. A load is not checkpointed, so it is refused in a workflow body:
//! call it from a step and use the value there.
//!
//! The stores go on [`Config::external_stores`](crate::Config::external_stores), or on
//! [`ClientDatabase::external_stores`](crate::ClientDatabase::external_stores), and need the
//! enterprise crate.

use std::any::Any;
use std::marker::PhantomData;
use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::checkpoint::{PendingStep, StepPlacement};
use crate::client::Client;
use crate::client_step::{
    AsValue, client_step, names as client_names, not_through_conductor, refuse_in_workflow_body,
};
use crate::context::Ctx;
use crate::db_connection::DbConnection;
use crate::error::{DurableError, EngineOnly, Error, Result};
use crate::instance::DBOS;
use crate::serialization::{PayloadEncoding, SerializationFormat, Serializer};
use crate::sysdb::types::{Timestamp, step_names};

/// The version of the refs this crate writes and reads.
pub const EXTERNAL_OBJECT_REF_VERSION: u32 = 1;
/// The serialization of bytes stored as they are, from [`ExternalBytes`].
pub(crate) const EXTERNAL_OBJECT_BYTES: &str = "bytes";
/// The encoding of bytes stored as they are.
pub(crate) const EXTERNAL_OBJECT_RAW: &str = "raw";
/// The encoding of a serialized value stored as its UTF-8 text.
pub(crate) const EXTERNAL_OBJECT_UTF8: &str = "utf8";

/// A reference to a value stored with [`store_external_object`], to load it back with
/// [`load_external_object`].
///
/// Small, and serializable: it is what a workflow checkpoints, passes to a step, or hands another
/// workflow in place of the value. The type parameter is the stored value's type, which a load
/// returns; it is not written out, so a ref read from elsewhere can be given any type with
/// [`cast`](Self::cast). Its seven fields are the shared ref format.
#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub struct ExternalObjectRef<T: ?Sized = ()> {
    /// The ref's format: 1 for the refs this crate writes, the only version it reads.
    pub version: u32,
    /// The ID of the store holding the object.
    pub store: String,
    /// The object's key in the store.
    pub key: String,
    /// The stored bytes' length.
    pub size: u64,
    /// The stored bytes' SHA-256, in lower-case hex.
    pub sha256: String,
    /// How the value was serialized: `bytes` for bytes stored as they are.
    pub serialization: String,
    /// How the serialized value was stored: `raw`, or `utf8` for serialized text.
    pub encoding: String,
    #[serde(skip)]
    value: PhantomData<fn() -> Box<T>>,
}

impl<T: ?Sized> ExternalObjectRef<T> {
    /// A ref at the current version to the object `key` in
    /// `store`, of `size` bytes whose SHA-256 is `sha256`.
    pub fn new(
        store: String,
        key: String,
        size: u64,
        sha256: String,
        serialization: String,
        encoding: String,
    ) -> Self {
        Self {
            version: EXTERNAL_OBJECT_REF_VERSION,
            store,
            key,
            size,
            sha256,
            serialization,
            encoding,
            value: PhantomData,
        }
    }

    /// The same ref, typed as holding a `U`.
    pub fn cast<U: ?Sized>(self) -> ExternalObjectRef<U> {
        let Self {
            version,
            store,
            key,
            size,
            sha256,
            serialization,
            encoding,
            value: _,
        } = self;
        ExternalObjectRef {
            version,
            store,
            key,
            size,
            sha256,
            serialization,
            encoding,
            value: PhantomData,
        }
    }

    /// The same ref, untyped.
    pub(crate) fn untyped(&self) -> ExternalObjectRef {
        self.clone().cast()
    }
}

impl<T: ?Sized> Clone for ExternalObjectRef<T> {
    fn clone(&self) -> Self {
        Self {
            version: self.version,
            store: self.store.clone(),
            key: self.key.clone(),
            size: self.size,
            sha256: self.sha256.clone(),
            serialization: self.serialization.clone(),
            encoding: self.encoding.clone(),
            value: PhantomData,
        }
    }
}

impl<T: ?Sized> std::fmt::Debug for ExternalObjectRef<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalObjectRef")
            .field("version", &self.version)
            .field("store", &self.store)
            .field("key", &self.key)
            .field("size", &self.size)
            .field("sha256", &self.sha256)
            .field("serialization", &self.serialization)
            .field("encoding", &self.encoding)
            .finish()
    }
}

impl<T: ?Sized> PartialEq for ExternalObjectRef<T> {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
            && self.store == other.store
            && self.key == other.key
            && self.size == other.size
            && self.sha256 == other.sha256
            && self.serialization == other.serialization
            && self.encoding == other.encoding
    }
}

impl<T: ?Sized> Eq for ExternalObjectRef<T> {}

/// Bytes to store as they are, without serialization: the fastest way to store a large object.
/// They load as a `Vec<u8>`.
///
/// ```no_run
/// # async fn f(data: Vec<u8>) -> dbos::Result<()> {
/// let stored = dbos::store_external_object(dbos::ExternalBytes(data)).await?;
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalBytes<B: AsRef<[u8]>>(pub B);

/// What [`store_external_object`] stores: a reference to a serializable value, or
/// [`ExternalBytes`].
///
/// Sealed: those two are the only kinds.
pub trait ExternalObject: sealed::Encode {
    /// The type the stored object loads as.
    type Stored: ?Sized;
}

impl<T: Serialize + ?Sized> ExternalObject for &T {
    type Stored = T;
}

impl<B: AsRef<[u8]>> ExternalObject for ExternalBytes<B> {
    type Stored = Vec<u8>;
}

/// What a ref's type loads as: itself, or the owned form of `str` and of a slice.
///
/// Sealed, and implemented for every deserializable type.
pub trait Loadable: sealed::Load {
    /// The value a load returns.
    type Value: DeserializeOwned + Send + 'static;
}

impl<T: DeserializeOwned + Send + 'static> Loadable for T {
    type Value = T;
}

impl Loadable for str {
    type Value = String;
}

impl<T: DeserializeOwned + Send + 'static> Loadable for [T] {
    type Value = Vec<T>;
}

mod sealed {
    use crate::serialization::PayloadEncoding;

    /// The encoding a value is serialized in.
    pub struct Encoder<'a>(pub(crate) &'a PayloadEncoding);

    /// A value's bytes, and how to read them back.
    pub struct Encoded {
        pub(crate) data: bytes::Bytes,
        pub(crate) serialization: String,
        pub(crate) encoding: &'static str,
    }

    pub trait Encode {
        fn encode(self, encoder: Encoder<'_>) -> crate::Result<Encoded>;
    }

    impl<T: serde::Serialize + ?Sized> Encode for &T {
        fn encode(self, encoder: Encoder<'_>) -> crate::Result<Encoded> {
            let text = crate::serialization::encode(&self, encoder.0, "external object")?;
            Ok(Encoded {
                data: bytes::Bytes::from(text),
                serialization: encoder.0.name().to_owned(),
                encoding: super::EXTERNAL_OBJECT_UTF8,
            })
        }
    }

    impl<B: AsRef<[u8]>> Encode for super::ExternalBytes<B> {
        fn encode(self, _: Encoder<'_>) -> crate::Result<Encoded> {
            Ok(Encoded {
                data: bytes::Bytes::copy_from_slice(self.0.as_ref()),
                serialization: super::EXTERNAL_OBJECT_BYTES.to_owned(),
                encoding: super::EXTERNAL_OBJECT_RAW,
            })
        }
    }

    pub trait Load {}

    impl<T: serde::de::DeserializeOwned + Send + 'static> Load for T {}
    impl Load for str {}
    impl<T: serde::de::DeserializeOwned + Send + 'static> Load for [T] {}
}

/// Where external objects' bytes live.
///
/// The enterprise crate has a filesystem store and an S3 store; an application may write its own.
/// Each call retries its own transient failures.
///
/// ```ignore
/// #[dbos::async_trait]
/// impl dbos::ExternalStore for MyStore { /* ... */ }
/// ```
#[async_trait::async_trait]
pub trait ExternalStore: Send + Sync + 'static {
    /// Names the store in refs, so it must not change while refs to the store exist.
    fn store_id(&self) -> &str;

    /// Writes `data` under `key`, replacing any object already there.
    async fn put(
        &self,
        key: &str,
        data: Bytes,
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// The object's bytes, or `None` when no object has `key`.
    async fn get(
        &self,
        key: &str,
    ) -> std::result::Result<Option<Bytes>, Box<dyn std::error::Error + Send + Sync>>;

    /// Deletes these objects; keys with no object are ignored.
    async fn delete(
        &self,
        keys: &[String],
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

/// The configured external stores, each with its own ID.
///
/// Equal only to its own clones, and an empty list to another empty one.
#[derive(Clone, Default)]
pub struct ExternalStores(Arc<[Arc<dyn ExternalStore>]>);

impl ExternalStores {
    /// These stores.
    pub fn new(stores: impl IntoIterator<Item = Arc<dyn ExternalStore>>) -> Self {
        Self(stores.into_iter().collect())
    }

    /// Whether there are none.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The stores, in the order they were given.
    pub(crate) fn as_slice(&self) -> &[Arc<dyn ExternalStore>] {
        &self.0
    }

    /// The stores, shared.
    pub(crate) fn shared(&self) -> Arc<[Arc<dyn ExternalStore>]> {
        Arc::clone(&self.0)
    }

    /// Refuses a store with an empty ID, and two with the same one.
    pub(crate) fn validate(&self) -> Result<()> {
        let mut ids = Vec::with_capacity(self.0.len());
        for (index, store) in self.0.iter().enumerate() {
            if store.store_id().is_empty() {
                return Err(Error::Config(format!(
                    "external_stores[{index}] has an empty store_id"
                )));
            }
            ids.push(store.store_id());
        }
        ids.sort_unstable();
        let mut repeated: Vec<&str> = ids
            .windows(2)
            .filter(|pair| pair[0] == pair[1])
            .map(|pair| pair[0])
            .collect();
        repeated.dedup();
        if !repeated.is_empty() {
            return Err(Error::Config(format!(
                "Each external store needs its own store_id, but these repeat: {}",
                repeated.join(", ")
            )));
        }
        Ok(())
    }
}

impl<S: ExternalStore> From<S> for ExternalStores {
    fn from(store: S) -> Self {
        Self::new([Arc::new(store) as Arc<dyn ExternalStore>])
    }
}

impl FromIterator<Arc<dyn ExternalStore>> for ExternalStores {
    fn from_iter<I: IntoIterator<Item = Arc<dyn ExternalStore>>>(stores: I) -> Self {
        Self::new(stores)
    }
}

impl PartialEq for ExternalStores {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || (self.0.is_empty() && other.0.is_empty())
    }
}

impl Eq for ExternalStores {}

impl std::fmt::Debug for ExternalStores {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|store| store.store_id()))
            .finish()
    }
}

/// The workflow execution a call is made from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalObjectCaller {
    /// The calling workflow, whose cache keeps the bytes.
    pub workflow_id: String,
    /// The token its execution owns it by: a store is refused once the execution has lost it.
    pub owner_xid: String,
}

/// One object to store: its bytes, already serialized.
#[derive(Debug, Clone)]
pub struct ExternalObjectStoreInput {
    /// The bytes to store.
    pub data: Bytes,
    /// How the value was serialized.
    pub serialization: String,
    /// How the serialized value is stored.
    pub encoding: &'static str,
    /// The workflow the object is kept for.
    pub owner_workflow_id: String,
    /// The caller's key, or `None` for a random one.
    pub key: Option<String>,
    /// The store the caller named, if it named one.
    pub store_id: Option<String>,
    /// Whether to cache the bytes for the caller.
    pub cache: bool,
    /// The calling execution, or `None` outside a workflow and for a client.
    pub caller: Option<ExternalObjectCaller>,
}

/// One object to load.
pub struct ExternalObjectLoadInput<'a> {
    /// The object's ref.
    pub object: ExternalObjectRef,
    /// Whether to cache the bytes for the caller.
    pub cache: bool,
    /// The calling workflow, which caches the bytes; `None` outside a workflow and for a client.
    pub caller_workflow_id: Option<String>,
    /// Called on the verified bytes, cached or downloaded, before they are cached.
    pub decode: &'a mut (dyn FnMut(&[u8]) -> Result<()> + Send),
}

/// Stores and loads external objects' bytes, for one executor or client.
#[async_trait::async_trait]
pub trait ExternalStorage: Send + Sync + 'static {
    /// Claims the object's key for its owner, uploads its bytes and returns its ref.
    async fn store(&self, input: ExternalObjectStoreInput) -> Result<ExternalObjectRef>;

    /// Fetches the object, verifies it against its ref and hands it to `input.decode`.
    async fn load(&self, input: ExternalObjectLoadInput<'_>) -> Result<()>;

    /// Drops what is kept for a workflow whose last execution in this process has ended.
    fn release_workflow(&self, workflow_id: &str);
}

/// Whether a workflow has an execution running in this process.
pub type IsActiveWorkflow = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// What the enterprise crate builds an [`ExternalStorage`] from.
#[derive(Clone)]
pub struct ExternalStorageOptions {
    /// The configured stores, each with its own ID, in the order they were given.
    pub stores: Arc<[Arc<dyn ExternalStore>]>,
    /// Whether a workflow still runs here; `None` for a client, which caches nothing.
    pub is_active_workflow: Option<IsActiveWorkflow>,
}

impl std::fmt::Debug for ExternalStorageOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalStorageOptions")
            .field(
                "stores",
                &self
                    .stores
                    .iter()
                    .map(|store| store.store_id())
                    .collect::<Vec<_>>(),
            )
            .field("is_active_workflow", &self.is_active_workflow.is_some())
            .finish()
    }
}

/// The message of [`Error::ExternalStoreNotConfigured`].
pub(crate) fn not_configured_message(store_id: Option<&str>, configured: &[String]) -> String {
    match store_id {
        Some(store_id) if !configured.is_empty() => format!(
            "External store {store_id} is not configured; the configured stores are {}",
            configured.join(", ")
        ),
        _ => "External objects require external_stores in the Config or the ClientDatabase"
            .to_owned(),
    }
}

