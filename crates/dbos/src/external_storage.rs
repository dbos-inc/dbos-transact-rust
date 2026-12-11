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
use crate::config::Config;
use crate::context::Ctx;
use crate::db_connection::DbConnection;
use crate::enterprise::Enterprise;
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
/// Owned bytes are stored without a copy, borrowed ones are copied; see [`IntoExternalBytes`].
///
/// ```no_run
/// # async fn f(data: Vec<u8>) -> dbos::Result<()> {
/// let stored = dbos::store_external_object(dbos::ExternalBytes(data)).await?;
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalBytes<B: IntoExternalBytes>(pub B);

/// What [`ExternalBytes`] holds.
///
/// Sealed. `Vec<u8>`, `Box<[u8]>`, `String`, [`Bytes`] and `BytesMut` are stored without a copy,
/// and `&Bytes` shares its buffer; `&[u8]`, `&[u8; N]`, `&Vec<u8>`, `&str` and `&String` are
/// copied. Any other owner of bytes, a memory map for one, goes in without a copy as
/// [`Bytes::from_owner`].
pub trait IntoExternalBytes: sealed::IntoBytes {}

impl<B: sealed::IntoBytes> IntoExternalBytes for B {}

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

impl<B: IntoExternalBytes> ExternalObject for ExternalBytes<B> {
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
    use bytes::Bytes;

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
                data: Bytes::from(text),
                serialization: encoder.0.name().to_owned(),
                encoding: super::EXTERNAL_OBJECT_UTF8,
            })
        }
    }

    impl<B: super::IntoExternalBytes> Encode for super::ExternalBytes<B> {
        fn encode(self, _: Encoder<'_>) -> crate::Result<Encoded> {
            Ok(Encoded {
                data: self.0.into_bytes(),
                serialization: super::EXTERNAL_OBJECT_BYTES.to_owned(),
                encoding: super::EXTERNAL_OBJECT_RAW,
            })
        }
    }

    pub trait IntoBytes {
        fn into_bytes(self) -> Bytes;
    }

    /// Owned: the buffer moves into the `Bytes`.
    macro_rules! moved {
        ($($owned:ty),*) => {$(
            impl IntoBytes for $owned {
                fn into_bytes(self) -> Bytes {
                    Bytes::from(self)
                }
            }
        )*};
    }
    moved!(Vec<u8>, Box<[u8]>, String, Bytes, bytes::BytesMut);

    /// Borrowed: copied, since the store outlives the borrow.
    macro_rules! copied {
        ($($borrowed:ty),*) => {$(
            impl IntoBytes for &$borrowed {
                fn into_bytes(self) -> Bytes {
                    Bytes::copy_from_slice(AsRef::<[u8]>::as_ref(self))
                }
            }
        )*};
    }
    copied!([u8], Vec<u8>, str, String);

    impl<const N: usize> IntoBytes for &[u8; N] {
        fn into_bytes(self) -> Bytes {
            Bytes::copy_from_slice(self)
        }
    }

    impl IntoBytes for &Bytes {
        fn into_bytes(self) -> Bytes {
            self.clone()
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

/// How [`store_external_object_with`] stores an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreExternalObjectOptions {
    /// The workflow the object is kept for; `None` is the calling workflow. Required outside a
    /// workflow. Retention deletes the object once its owner is gone.
    pub owner: Option<String>,
    /// Stores the object under this key in its owner's namespace, so storing again overwrites it;
    /// `None` is a random key. `/`-separated segments of letters, digits, `.`, `_`, `=` and `-`,
    /// each starting with a letter or digit, up to 512 characters.
    pub key: Option<String>,
    /// The store to use; required when several stores are configured.
    pub store_id: Option<String>,
    /// Whether to keep the bytes in memory for the calling workflow while it runs in this process,
    /// so its loads of the object read no store. Defaults to `true`.
    pub cache: bool,
    /// How a value is serialized: [`SerializationFormat::Default`] is the calling workflow's
    /// encoding, or the configured [`Serializer`] outside one. [`ExternalBytes`] are stored as
    /// they are, whatever this says.
    pub serialization: SerializationFormat,
}

impl Default for StoreExternalObjectOptions {
    fn default() -> Self {
        Self {
            owner: None,
            key: None,
            store_id: None,
            cache: true,
            serialization: SerializationFormat::Default,
        }
    }
}

/// How [`Client::store_external_object_with`] stores an object.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientStoreExternalObjectOptions {
    /// Stores the object under this key in its owner's namespace, so storing again overwrites it;
    /// `None` is a random key. `/`-separated segments of letters, digits, `.`, `_`, `=` and `-`,
    /// each starting with a letter or digit, up to 512 characters.
    pub key: Option<String>,
    /// The store to use; required when several stores are configured.
    pub store_id: Option<String>,
    /// How a value is serialized: [`SerializationFormat::Default`] is the client's
    /// [`Serializer`]. [`ExternalBytes`] are stored as they are, whatever this says.
    pub serialization: SerializationFormat,
}

/// What a store's options come to once its owner is known, for an application and a client alike.
struct StoreArguments {
    owner: String,
    key: Option<String>,
    store_id: Option<String>,
    cache: bool,
    caller: Option<ExternalObjectCaller>,
}

impl StoreArguments {
    /// Refuses an empty owner or store ID.
    fn validate(&self) -> Result<()> {
        if self.owner.is_empty() {
            return Err(Error::InvalidArgument {
                operation: STORE.into(),
                detail: "invalid external object owner: a workflow ID must be a non-empty string"
                    .to_owned(),
            });
        }
        if self.store_id.as_deref() == Some("") {
            return Err(Error::InvalidArgument {
                operation: STORE.into(),
                detail: "invalid store ID: a store ID must be a non-empty string".to_owned(),
            });
        }
        Ok(())
    }

    /// Checks the arguments, then encodes `value` as the storage's input.
    fn input<V: ExternalObject>(
        self,
        value: V,
        encoding: &PayloadEncoding,
    ) -> Result<ExternalObjectStoreInput> {
        self.validate()?;
        let encoded = value.encode(sealed::Encoder(encoding))?;
        Ok(ExternalObjectStoreInput {
            data: encoded.data,
            serialization: encoded.serialization,
            encoding: encoded.encoding,
            owner_workflow_id: self.owner,
            key: self.key,
            store_id: self.store_id,
            cache: self.cache,
            caller: self.caller,
        })
    }
}

impl ClientStoreExternalObjectOptions {
    /// The arguments of a client's store for `owner`, which caches nothing.
    fn arguments(&self, owner: &str) -> StoreArguments {
        StoreArguments {
            owner: owner.to_owned(),
            key: self.key.clone(),
            store_id: self.store_id.clone(),
            cache: false,
            caller: None,
        }
    }
}

/// How [`load_external_object_with`] loads an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoadExternalObjectOptions {
    /// Whether to keep the downloaded bytes in memory for the calling workflow while it runs in
    /// this process. Defaults to `true`.
    pub cache: bool,
}

impl Default for LoadExternalObjectOptions {
    fn default() -> Self {
        Self { cache: true }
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

const STORE: &str = "store_external_object";
const LOAD: &str = "load_external_object";

/// Stores `value` in an external store and returns a ref to it, for the calling workflow.
///
/// A reference to a serializable value is serialized as the calling workflow's encoding;
/// [`ExternalBytes`] are stored as they are. The object belongs to the calling workflow, and
/// retention deletes it once that workflow is gone.
///
/// A step of the calling workflow, recorded as `DBOS.storeExternalObject` with the ref as its
/// output, so a replay hands back the ref without storing again. An execution that stops before
/// the step is recorded stores again when it is recovered: under a new random key, unless
/// [`StoreExternalObjectOptions::key`] names one, which the second store overwrites. With no store
/// configured the step records [`Error::ExternalStoreNotConfigured`]; an empty owner or store ID
/// is refused before the step, and nothing is recorded. Inside a step it is plain, so a retry of
/// the step stores again. Outside a workflow it is [`Error::NotInWorkflow`]: use
/// [`DBOS::store_external_object`].
///
/// A [fork](DBOS::fork) does not own its original's objects: the stores it replays hand back refs
/// to objects the original owns. Once retention has deleted the original, a load of one in the
/// fork is [`Error::ExternalObjectMissing`].
///
/// ```no_run
/// # #[derive(serde::Serialize, serde::Deserialize)] struct Report;
/// # async fn f(report: Report) -> dbos::Result<()> {
/// let stored: dbos::ExternalObjectRef<Report> = dbos::store_external_object(&report).await?;
/// # Ok(()) }
/// ```
pub fn store_external_object<V, E>(
    value: V,
) -> PendingStep<'static, ExternalObjectRef<V::Stored>, E>
where
    V: ExternalObject,
    V::Stored: 'static,
    E: DurableError,
{
    store_external_object_with(value, StoreExternalObjectOptions::default())
}

/// [`store_external_object`], with [`StoreExternalObjectOptions`] rather than the defaults.
pub fn store_external_object_with<V, E>(
    value: V,
    options: StoreExternalObjectOptions,
) -> PendingStep<'static, ExternalObjectRef<V::Stored>, E>
where
    V: ExternalObject,
    V::Stored: 'static,
    E: DurableError,
{
    let built = StepPlacement::ambient_db_connection(STORE).and_then(|db_conn| {
        let prepared = prepare_store(&db_conn, value, options)?;
        let placement = StepPlacement::of(&db_conn, STORE)?;
        Ok((prepared, placement))
    });
    pending_store(built)
}

/// Loads the value `object` refers to: call it from a step, and use the value there.
///
/// The bytes are checked against the ref's size and SHA-256 before they are decoded. In a
/// workflow body it is [`Error::InWorkflowBody`], since a load is not checkpointed: a step's
/// output is, so return only a small result from the step. Outside a workflow it is
/// [`Error::NotInWorkflow`]: use [`DBOS::load_external_object`].
///
/// Bytes stored as [`ExternalBytes`] load as a `Vec<u8>`. A load only reads: a retried step loads
/// again, from the cache or the store, and a replay hands back the step's recorded output
/// without loading.
pub async fn load_external_object<T: Loadable + ?Sized>(
    object: &ExternalObjectRef<T>,
) -> Result<T::Value> {
    load_external_object_with(object, LoadExternalObjectOptions::default()).await
}

/// [`load_external_object`], with [`LoadExternalObjectOptions`] rather than the defaults.
pub async fn load_external_object_with<T: Loadable + ?Sized>(
    object: &ExternalObjectRef<T>,
    options: LoadExternalObjectOptions,
) -> Result<T::Value> {
    refuse_in_workflow_body(LOAD)?;
    let db_conn = StepPlacement::ambient_db_connection(LOAD)?;
    load_through(&db_conn, object, options).await
}

impl DBOS {
    /// Stores `value` in an external store and returns a ref to it. See the free
    /// [`store_external_object`]; outside a workflow, name the owner with
    /// [`store_external_object_with`](Self::store_external_object_with). Outside a workflow
    /// nothing is recorded, so a call made again stores again: under a new random key, unless
    /// [`StoreExternalObjectOptions::key`] names one, which the second store overwrites.
    pub fn store_external_object<V>(
        &self,
        value: V,
    ) -> PendingStep<'static, ExternalObjectRef<V::Stored>>
    where
        V: ExternalObject,
        V::Stored: 'static,
    {
        self.store_external_object_with(value, StoreExternalObjectOptions::default())
    }

    /// [`store_external_object`](Self::store_external_object), with
    /// [`StoreExternalObjectOptions`] rather than the defaults.
    pub fn store_external_object_with<V>(
        &self,
        value: V,
        options: StoreExternalObjectOptions,
    ) -> PendingStep<'static, ExternalObjectRef<V::Stored>>
    where
        V: ExternalObject,
        V::Stored: 'static,
    {
        let built = self.executor(STORE).and_then(|executor| {
            let prepared = prepare_store(executor.db_connection(), value, options)?;
            let (_, placement) = StepPlacement::taken(Ok(executor), STORE)?;
            Ok((prepared, placement))
        });
        pending_store(built)
    }

    /// Loads the value `object` refers to, from a step or outside a workflow. See the free
    /// [`load_external_object`]. A load only reads, so a call made again loads again.
    pub async fn load_external_object<T: Loadable + ?Sized>(
        &self,
        object: &ExternalObjectRef<T>,
    ) -> Result<T::Value> {
        self.load_external_object_with(object, LoadExternalObjectOptions::default())
            .await
    }

    /// [`load_external_object`](Self::load_external_object), with
    /// [`LoadExternalObjectOptions`] rather than the defaults.
    pub async fn load_external_object_with<T: Loadable + ?Sized>(
        &self,
        object: &ExternalObjectRef<T>,
        options: LoadExternalObjectOptions,
    ) -> Result<T::Value> {
        let executor = self.executor(LOAD)?;
        refuse_in_workflow_body(LOAD)?;
        load_through(executor.db_connection(), object, options).await
    }
}

impl Client {
    /// Stores `value` in an external store for the workflow `owner`, and returns a ref to it.
    ///
    /// The object is serialized in the client's serializer, and retention deletes it once
    /// `owner` is gone. Outside a workflow nothing is recorded, so a call made again stores again:
    /// under a new random key, unless [`ClientStoreExternalObjectOptions::key`] names one, which
    /// the second store overwrites.
    ///
    /// From a workflow body it is a step, recorded as `DBOSClient.storeExternalObject` with the
    /// ref as its output, so a replay hands back the ref without storing again; a workflow
    /// recovered before the step is recorded stores again, as above. A client with no
    /// store records [`Error::ExternalStoreNotConfigured`] there, and one connected through
    /// Conductor [`Error::NotSupportedThroughConductor`]; an empty owner or store ID is refused
    /// before the step, and nothing is recorded.
    pub fn store_external_object<'a, V>(
        &self,
        owner: &str,
        value: V,
    ) -> PendingStep<'a, ExternalObjectRef<V::Stored>>
    where
        V: ExternalObject,
        V::Stored: 'a,
    {
        self.store_external_object_with(owner, value, ClientStoreExternalObjectOptions::default())
    }

    /// [`store_external_object`](Self::store_external_object), with
    /// [`ClientStoreExternalObjectOptions`] rather than the defaults.
    pub fn store_external_object_with<'a, V>(
        &self,
        owner: &str,
        value: V,
        options: ClientStoreExternalObjectOptions,
    ) -> PendingStep<'a, ExternalObjectRef<V::Stored>>
    where
        V: ExternalObject,
        V::Stored: 'a,
    {
        let arguments = options.arguments(owner);
        let Some(db_conn) = self.database() else {
            return not_through_conductor(
                client_names::STORE_EXTERNAL_OBJECT,
                STORE,
                arguments.validate(),
            );
        };
        let db_conn = Arc::clone(db_conn);
        let encoding =
            PayloadEncoding::resolve(options.serialization, db_conn.serializer().encoding());
        let built = arguments.input(value, &encoding);
        client_step(
            client_names::STORE_EXTERNAL_OBJECT,
            built,
            move |input| async move {
                let stored = storage(&db_conn)?
                    .store(input)
                    .await
                    .map_err(engine_terms)?;
                Ok(stored.cast())
            },
            AsValue,
        )
    }

    /// Loads the value `object` refers to. Refused in a workflow body: call it from a step. A load
    /// only reads, so a retry loads again.
    pub async fn load_external_object<T: Loadable + ?Sized>(
        &self,
        object: &ExternalObjectRef<T>,
    ) -> Result<T::Value> {
        self.load_external_object_with(object, LoadExternalObjectOptions::default())
            .await
    }

    /// [`load_external_object`](Self::load_external_object), with
    /// [`LoadExternalObjectOptions`] rather than the defaults.
    pub async fn load_external_object_with<T: Loadable + ?Sized>(
        &self,
        object: &ExternalObjectRef<T>,
        options: LoadExternalObjectOptions,
    ) -> Result<T::Value> {
        refuse_in_workflow_body(client_names::LOAD_EXTERNAL_OBJECT)?;
        let Some(db_conn) = self.database() else {
            return Err(Error::NotSupportedThroughConductor {
                operation: LOAD.into(),
            });
        };
        load_from(
            &**storage(db_conn)?,
            db_conn.serializer(),
            object,
            options,
            None,
        )
        .await
    }
}

/// The enterprise crate that builds the storage, when any store is configured.
pub(crate) fn enterprise(config: &Config) -> Result<Option<Enterprise>> {
    if config.external_stores.is_empty() {
        return Ok(None);
    }
    // The entitlement check passes on DBOS Cloud without the crate.
    config.enterprise.clone().map(Some).ok_or_else(|| {
        crate::enterprise::missing_crate(crate::entitlements::EXTERNAL_STORAGE.description)
    })
}

/// The connection's external storage, or the error for none configured.
fn storage(db_conn: &DbConnection) -> Result<&Arc<dyn ExternalStorage>> {
    db_conn
        .external_storage()
        .ok_or_else(|| Error::ExternalStoreNotConfigured {
            store_id: None,
            configured: Vec::new(),
        })
}

/// An application's store, ready to run as a step.
struct PreparedStore {
    /// Looked up after the replay check, so its absence is the step's error.
    storage: Result<Arc<dyn ExternalStorage>>,
    input: ExternalObjectStoreInput,
}

/// Checks a store's options and encodes its value, for an application's call: in the calling
/// workflow's encoding, owned by it unless the options name another owner.
fn prepare_store<V: ExternalObject>(
    db_conn: &DbConnection,
    value: V,
    options: StoreExternalObjectOptions,
) -> Result<PreparedStore> {
    let caller = Ctx::with_current(|ctx| {
        ctx.map(|ctx| ExternalObjectCaller {
            workflow_id: ctx.workflow_id().to_owned(),
            owner_xid: ctx.owner_xid().to_owned(),
        })
    });
    let owner = match (&options.owner, &caller) {
        (Some(owner), _) => owner.clone(),
        (None, Some(caller)) => caller.workflow_id.clone(),
        (None, None) => {
            return Err(Error::InvalidArgument {
                operation: STORE.into(),
                detail: "store_external_object called outside a workflow requires an owner: set \
                         `owner` in the StoreExternalObjectOptions"
                    .to_owned(),
            });
        }
    };
    let encoding = PayloadEncoding::resolve_ambient(options.serialization, db_conn.serializer());
    let arguments = StoreArguments {
        owner,
        key: options.key,
        store_id: options.store_id,
        cache: options.cache,
        caller,
    };
    Ok(PreparedStore {
        input: arguments.input(value, &encoding)?,
        storage: storage(db_conn).cloned(),
    })
}

/// An application's store as a step: replayed if recorded, otherwise stored and recorded.
fn pending_store<T: ?Sized + 'static, E: DurableError>(
    built: crate::checkpoint::Built<PreparedStore>,
) -> PendingStep<'static, ExternalObjectRef<T>, E> {
    let name = step_names::STORE_EXTERNAL_OBJECT;
    PendingStep::placed(name, built, move |prepared, placement| async move {
        let stored: Result<ExternalObjectRef> = async {
            if let Some(replayed) = placement.replay(name, &AsValue).await? {
                return Ok(replayed);
            }
            let started_at = Timestamp::now();
            let answer = async {
                let storage = prepared.storage?;
                storage.store(prepared.input).await.map_err(engine_terms)
            }
            .await;
            placement.settle(name, &AsValue, started_at, answer).await
        }
        .await;
        stored.map(ExternalObjectRef::cast).map_err(Error::lift)
    })
}

/// A system-database failure of the storage's, lifted as the engine's own are: a cancelled
/// workflow is [`Error::WorkflowCancelled`].
fn engine_terms(error: Error) -> Error {
    match error {
        Error::SystemDatabase(error) => Error::from_sysdb(error),
        other => other,
    }
}

/// Loads through an application's connection, caching for the calling workflow.
async fn load_through<T: Loadable + ?Sized>(
    db_conn: &DbConnection,
    object: &ExternalObjectRef<T>,
    options: LoadExternalObjectOptions,
) -> Result<T::Value> {
    let caller = crate::context::workflow_id();
    load_from(
        &**storage(db_conn)?,
        db_conn.serializer(),
        object,
        options,
        caller,
    )
    .await
}

async fn load_from<T: Loadable + ?Sized>(
    storage: &dyn ExternalStorage,
    configured: &Serializer,
    object: &ExternalObjectRef<T>,
    options: LoadExternalObjectOptions,
    caller_workflow_id: Option<String>,
) -> Result<T::Value> {
    let mut value = None;
    let mut decode = |data: &[u8]| -> Result<()> {
        value = Some(decode_object::<T::Value>(
            data,
            &object.serialization,
            &object.encoding,
            configured,
        )?);
        Ok(())
    };
    storage
        .load(ExternalObjectLoadInput {
            object: object.untyped(),
            cache: options.cache,
            caller_workflow_id,
            decode: &mut decode,
        })
        .await?;
    value.ok_or_else(|| {
        Error::Config("the external storage returned without decoding the object".to_owned())
    })
}

/// Decodes an object's verified bytes into `V`.
fn decode_object<V: DeserializeOwned + 'static>(
    data: &[u8],
    serialization: &str,
    encoding: &str,
    configured: &Serializer,
) -> Result<V> {
    if encoding == EXTERNAL_OBJECT_RAW && serialization == EXTERNAL_OBJECT_BYTES {
        let bytes: Box<dyn Any> = Box::new(data.to_vec());
        return bytes
            .downcast::<V>()
            .map(|bytes| *bytes)
            .map_err(|_| Error::Deserialization {
                what: "external object".into(),
                message: format!(
                    "the object holds bytes, which load as Vec<u8>, not {}",
                    std::any::type_name::<V>()
                ),
                source: None,
            });
    }
    if encoding != EXTERNAL_OBJECT_UTF8 {
        return Err(Error::InvalidArgument {
            operation: LOAD.into(),
            detail: format!(
                "Unsupported external object encoding {encoding} (serialization \
                 {serialization}); store the object as bytes or with portable serialization to \
                 read it from Rust"
            ),
        });
    }
    let text = std::str::from_utf8(data).map_err(|error| Error::Deserialization {
        what: "external object".into(),
        message: error.to_string(),
        source: None,
    })?;
    crate::serialization::decode_tagged::<V, EngineOnly>(
        Some(text),
        Some(serialization),
        configured,
        "external object",
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct Report {
        title: String,
        pages: u32,
    }

    fn encoded<V: ExternalObject>(value: V, encoding: &PayloadEncoding) -> sealed::Encoded {
        value.encode(sealed::Encoder(encoding)).unwrap()
    }

    /// A ref in the shared format, its fields in the shared order.
    const SHARED_REF: &str = r#"{"version":1,"store":"s3://bucket/dbos","key":"owner/report","size":28,"sha256":"5c8d6d32ea8a0c2c4dc0b8a3c3a2b6b3d0d0d1c2b0e5a4b7f8e9d0c1b2a3f4e5","serialization":"portable_json","encoding":"utf8"}"#;

    #[test]
    fn a_ref_serializes_as_the_shared_format_in_its_field_order() {
        let object: ExternalObjectRef<Report> = serde_json::from_str(SHARED_REF).unwrap();
        assert_eq!(
            object,
            ExternalObjectRef::new(
                "s3://bucket/dbos".to_owned(),
                "owner/report".to_owned(),
                28,
                "5c8d6d32ea8a0c2c4dc0b8a3c3a2b6b3d0d0d1c2b0e5a4b7f8e9d0c1b2a3f4e5".to_owned(),
                "portable_json".to_owned(),
                "utf8".to_owned(),
            )
        );
        // The same text, its fields in the same order.
        assert_eq!(serde_json::to_string(&object).unwrap(), SHARED_REF);
        let untyped: ExternalObjectRef = object.clone().cast();
        assert_eq!(untyped.cast::<Report>(), object);
    }

    #[test]
    fn a_value_is_stored_as_its_encodings_text_and_bytes_as_they_are() {
        let report = Report {
            title: "q3".to_owned(),
            pages: 2,
        };
        let native = encoded(&report, &PayloadEncoding::Native);
        assert_eq!(native.serialization, "rust_serde");
        assert_eq!(native.encoding, EXTERNAL_OBJECT_UTF8);
        assert_eq!(&native.data[..], br#"{"title":"q3","pages":2}"#);
        let portable = encoded(&report, &PayloadEncoding::Portable);
        assert_eq!(portable.serialization, "portable_json");
        let raw = encoded(ExternalBytes(vec![0u8, 255]), &PayloadEncoding::Portable);
        assert_eq!(raw.serialization, EXTERNAL_OBJECT_BYTES);
        assert_eq!(raw.encoding, EXTERNAL_OBJECT_RAW);
        assert_eq!(&raw.data[..], &[0u8, 255]);
    }

    #[test]
    fn owned_bytes_are_stored_without_a_copy_and_borrowed_ones_copied() {
        let encoding = PayloadEncoding::Portable;
        let vec = vec![7u8; 64];
        let at = vec.as_ptr();
        assert_eq!(encoded(ExternalBytes(vec), &encoding).data.as_ptr(), at);
        let mut spare = Vec::with_capacity(128);
        spare.extend_from_slice(&[7u8; 64]);
        let at = spare.as_ptr();
        assert_eq!(encoded(ExternalBytes(spare), &encoding).data.as_ptr(), at);
        let shared = Bytes::from(vec![7u8; 64]);
        assert_eq!(
            encoded(ExternalBytes(shared.clone()), &encoding)
                .data
                .as_ptr(),
            shared.as_ptr()
        );
        assert_eq!(
            encoded(ExternalBytes(&shared), &encoding).data.as_ptr(),
            shared.as_ptr()
        );
        let text = String::from("text");
        let at = text.as_ptr();
        assert_eq!(encoded(ExternalBytes(text), &encoding).data.as_ptr(), at);

        let borrowed = vec![7u8; 64];
        let copy = encoded(ExternalBytes(&borrowed), &encoding).data;
        assert_ne!(copy.as_ptr(), borrowed.as_ptr());
        assert_eq!(copy, borrowed);
        let copy = encoded(ExternalBytes(&borrowed[..]), &encoding).data;
        assert_ne!(copy.as_ptr(), borrowed.as_ptr());
        assert_eq!(&encoded(ExternalBytes(b"raw"), &encoding).data[..], b"raw");
        assert_eq!(&encoded(ExternalBytes("str"), &encoding).data[..], b"str");
    }

    #[test]
    fn each_kind_decodes_back_and_bytes_only_as_bytes() {
        let configured = Serializer::default();
        let report: Report = decode_object(
            br#"{"title":"q3","pages":2}"#,
            "rust_serde",
            "utf8",
            &configured,
        )
        .unwrap();
        assert_eq!(report.pages, 2);
        let text: String = decode_object(br#""hi""#, "portable_json", "utf8", &configured).unwrap();
        assert_eq!(text, "hi");
        let bytes: Vec<u8> = decode_object(&[1, 2], "bytes", "raw", &configured).unwrap();
        assert_eq!(bytes, [1, 2]);
        let refused = decode_object::<String>(&[1, 2], "bytes", "raw", &configured).unwrap_err();
        assert!(refused.to_string().contains("load as Vec<u8>"), "{refused}");
    }

    #[test]
    fn a_raw_or_unknown_serialization_is_refused() {
        let configured = Serializer::default();
        let raw = decode_object::<u32>(b"1", "DBOS_JSON", "raw", &configured).unwrap_err();
        assert!(
            matches!(&raw, Error::InvalidArgument { detail, .. }
                if detail.contains("Unsupported external object encoding raw")),
            "{raw}"
        );
        for name in ["py_pickle", "DBOS_JSON"] {
            let unknown = decode_object::<u32>(b"1", name, "utf8", &configured).unwrap_err();
            assert!(
                matches!(&unknown, Error::UnknownSerialization { name: found } if found == name),
                "{unknown}"
            );
        }
    }

    struct Named(&'static str);

    #[async_trait::async_trait]
    impl ExternalStore for Named {
        fn store_id(&self) -> &str {
            self.0
        }
        async fn put(
            &self,
            _: &str,
            _: Bytes,
        ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
        async fn get(
            &self,
            _: &str,
        ) -> std::result::Result<Option<Bytes>, Box<dyn std::error::Error + Send + Sync>> {
            Ok(None)
        }
        async fn delete(
            &self,
            _: &[String],
        ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
    }

    pub(crate) fn stores(ids: &[&'static str]) -> ExternalStores {
        ids.iter()
            .map(|id| Arc::new(Named(id)) as Arc<dyn ExternalStore>)
            .collect()
    }

    #[test]
    fn stores_need_their_own_non_empty_ids() {
        stores(&["a", "b"]).validate().unwrap();
        let repeated = stores(&["b", "a", "b", "c", "a"]).validate().unwrap_err();
        assert_eq!(
            repeated.to_string(),
            "invalid configuration: Each external store needs its own store_id, but these \
             repeat: a, b"
        );
        let empty = stores(&["a", ""]).validate().unwrap_err();
        assert!(empty.to_string().contains("external_stores[1]"), "{empty}");
    }

    #[test]
    fn a_store_list_is_equal_to_its_clones_and_empty_to_empty() {
        let configured = stores(&["a"]);
        assert_eq!(configured, configured.clone());
        assert_ne!(configured, stores(&["a"]));
        assert_eq!(ExternalStores::default(), stores(&[]));
        assert_eq!(format!("{configured:?}"), r#"["a"]"#);
    }

    #[test]
    fn not_configured_names_the_store_and_the_configured_ones() {
        assert_eq!(
            not_configured_message(None, &[]),
            "External objects require external_stores in the Config or the ClientDatabase"
        );
        assert_eq!(
            not_configured_message(Some("x"), &["a".to_owned(), "b".to_owned()]),
            "External store x is not configured; the configured stores are a, b"
        );
    }
}
