//! Shared catalog query, decode, and resolve helpers.

pub mod cache;

#[cfg(feature = "pg")]
pub(crate) mod owner;

#[cfg(feature = "pg")]
pub mod resolve;

pub use koldstore_catalog::{decode, queries};

/// PostgreSQL major version this build runs under (an extension is built per major).
#[cfg(feature = "pg")]
#[must_use]
pub(crate) const fn pg_major() -> u32 {
    pgrx::pg_sys::PG_VERSION_NUM / 10000
}

/// The `cold_segment_index.codec_version` this server writes, and expects when it reads, for a
/// column of `type_oid`: version-tagged for printed-text non-key columns (see
/// [`koldstore_sortkey::index_codec_version`]), so statistics of text another major printed are
/// ignored rather than compared with literals this major prints.
#[cfg(feature = "pg")]
#[must_use]
pub(crate) const fn index_codec(type_oid: u32, is_key: bool) -> i16 {
    koldstore_sortkey::index_codec_version(type_oid, is_key, pg_major())
}
