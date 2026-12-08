//! The advisory lock keys of the on-database lock protocol.
//!
//! Every key here is derived from a lock's name alone, with no I/O, so that every process that
//! names a lock the same way, whatever its language, takes the same key and excludes the others.

/// A claim lock's name: its parts as a compact JSON array.
///
/// **A claim lock's name is part of the on-database protocol**, so claimers in any language on the
/// same queue take the same lock and exclude each other. That makes the exact text part of the
/// protocol: no whitespace, `null` for a missing part, quotes, backslashes and control characters
/// escaped, and every other character, non-ASCII included, written as itself — which is what
/// `serde_json` writes.
fn lock_name(parts: &[Option<&str>]) -> String {
    serde_json::to_string(parts).expect("a list of strings always serializes")
}

/// The SHA-256 of `text`'s UTF-8 bytes, from which the advisory lock keys are read.
fn sha256(text: &str) -> [u8; 32] {
    use sha2::Digest;
    sha2::Sha256::digest(text.as_bytes()).into()
}

/// The single-`bigint` advisory lock key a lock named `name` takes, for
/// `pg_try_advisory_xact_lock(key)` and its kin: the first eight bytes of the SHA-256 of `name`'s
/// UTF-8 bytes, read as a big-endian signed integer.
///
/// **Part of the on-database protocol**: every process that names a lock the same way takes the
/// same key, whatever its language, so they exclude each other. The enterprise crate reaches this
/// through `dbos::__enterprise::advisory_lock_key`.
pub fn advisory_lock_key(name: &str) -> i64 {
    let digest = sha256(name);
    i64::from_be_bytes(digest[..8].try_into().expect("eight bytes"))
}

/// The `bigint` advisory lock a claim spending a shared budget takes.
///
/// The [`advisory_lock_key`] of `["dbos.queue_claim", schema, queue, partition]`. `partition` is
/// `None` for a claim that locks the whole queue.
pub(crate) fn queue_claim_lock_key(schema: &str, queue: &str, partition: Option<&str>) -> i64 {
    advisory_lock_key(&lock_name(&[
        Some("dbos.queue_claim"),
        Some(schema),
        Some(queue),
        partition,
    ]))
}

/// The first of the two `int` keys the partitioned sweep locks each partition with: the queue's.
///
/// Bytes 4–7 of the SHA-256 of `["dbos.partition_claim", schema, queue]`, read as a big-endian
/// signed integer, which is the low half of that name's `bigint` key.
pub(crate) fn partition_claim_queue_id(schema: &str, queue: &str) -> i32 {
    let name = lock_name(&[Some("dbos.partition_claim"), Some(schema), Some(queue)]);
    let digest = sha256(&name);
    i32::from_be_bytes(digest[4..8].try_into().expect("four bytes"))
}

/// The second of the sweep's two `int` keys: the first four bytes of the SHA-256 of the
/// partition key itself, read as a big-endian signed integer.
pub(crate) fn partition_claim_lock_id(partition: &str) -> i32 {
    let digest = sha256(partition);
    i32::from_be_bytes(digest[..4].try_into().expect("four bytes"))
}

#[cfg(test)]
mod tests {
    use super::{
        advisory_lock_key, lock_name, partition_claim_lock_id, partition_claim_queue_id,
        queue_claim_lock_key,
    };

    /// The retention lock's key for schema `dbos`, a fixed vector of the on-database protocol.
    #[test]
    fn an_advisory_lock_key_is_the_leading_bytes_of_the_names_sha256() {
        assert_eq!(
            advisory_lock_key("dbos.retention.dbos"),
            7208852302618897048
        );
        // SHA-256("") begins e3b0c442 98fc1c14: the sign bit set, so the key is negative.
        assert_eq!(
            advisory_lock_key(""),
            i64::from_be_bytes([0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14])
        );
    }

    /// **The claim lock keys follow the on-database protocol's formula**, or claimers in different
    /// languages on the same queue would take different locks and both spend the budget.
    ///
    /// The expected values pin that formula: the name as compact JSON, then the SHA-256 of its
    /// UTF-8 bytes read big-endian — its first eight bytes for a claim lock, bytes 4–7 of the
    /// partition-claim name and bytes 0–3 of the partition key's own hash for the sweep's pair.
    #[test]
    fn claim_lock_keys_follow_the_shared_formula() {
        // The name itself, character for character.
        assert_eq!(
            lock_name(&[Some("dbos.queue_claim"), Some("dbos"), Some("orders"), None]),
            r#"["dbos.queue_claim","dbos","orders",null]"#
        );
        assert_eq!(
            lock_name(&[Some("q\"\u{1}\u{8}\u{c}\u{7f}\u{2028}é😀")]),
            "[\"q\\\"\\u0001\\b\\f\u{7f}\u{2028}é😀\"]",
            "quotes and control characters escaped, nothing else"
        );

        for (schema, queue, partition, key) in [
            ("dbos", "orders", None, 8929993115748756812),
            ("dbos", "orders", Some("alpha"), -5914539597006512337),
            (
                "my_schema",
                "queue \"q\"",
                Some("ключ-é😀"),
                -5686958513727008818,
            ),
            (
                "dbos",
                "tab\tq",
                Some("line\nbreak\\"),
                -3481558939802086868,
            ),
            (
                "dbos",
                "q\u{1}\u{8}\u{c}\u{7f}\u{2028}",
                None,
                -6693096782072589637,
            ),
        ] {
            assert_eq!(
                queue_claim_lock_key(schema, queue, partition),
                key,
                "{schema} {queue:?} {partition:?}"
            );
        }

        assert_eq!(partition_claim_queue_id("dbos", "orders"), 90898642);
        for (partition, id) in [
            ("alpha", -1898711379),
            ("p0", 379280258),
            ("ключ-é😀", 1192220896),
        ] {
            assert_eq!(partition_claim_lock_id(partition), id, "{partition:?}");
        }
    }
}
