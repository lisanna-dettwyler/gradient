/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

//! The source NARs a project's build requests were finalized from, by content hash. A later
//! build request of the same source names the hash and skips the upload: the server creates
//! it from the recorded store path. The hash is the server's own (blake3 over the NAR it
//! stored), never a client's claim.

use std::time::Duration;

use sea_orm::{ConnectionTrait, DbErr};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizedSourceNar {
    pub store_path: String,
    pub nar_size: u64,
}

crate::sql! {
    RECORD_FINALIZED_SOURCE_NAR =
        "INSERT INTO finalized_source_nars \
             (project, content_hash, store_path, nar_size, finalized_at, last_used_at) \
         VALUES ($1::uuid, $2::text, $3::text, $4::int8, \
             now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC') \
         ON CONFLICT (project, content_hash) DO UPDATE SET store_path = excluded.store_path, \
             nar_size = excluded.nar_size, finalized_at = excluded.finalized_at, \
             last_used_at = excluded.last_used_at",
        params = [NewUuid, Text("hash"), Text("/nix/store/hash-source"), Int(1)];

    FIND_FINALIZED_SOURCE_NAR =
        "SELECT store_path, nar_size FROM finalized_source_nars \
         WHERE project = $1::uuid AND content_hash = $2::text",
        params = [NewUuid, Text("hash")];

    TOUCH_FINALIZED_SOURCE_NAR =
        "UPDATE finalized_source_nars SET last_used_at = now() AT TIME ZONE 'UTC' \
         WHERE project = $1::uuid AND content_hash = $2::text",
        params = [NewUuid, Text("hash")];

    DELETE_FINALIZED_SOURCE_NAR =
        "DELETE FROM finalized_source_nars WHERE project = $1::uuid AND content_hash = $2::text",
        params = [NewUuid, Text("hash")];

    DELETE_FINALIZED_SOURCE_NARS_UNUSED =
        "DELETE FROM finalized_source_nars \
         WHERE last_used_at < (now() AT TIME ZONE 'UTC') - make_interval(secs => $1::int8)",
        params = [Int(2592000)];
}

/// Records that `project`'s build requests of the source NAR with `content_hash` read
/// `store_path`; a repeated upload of the same source replaces the record.
pub async fn record_finalized_source_nar<C: ConnectionTrait>(
    db: &C,
    project: Uuid,
    content_hash: &str,
    store_path: &str,
    nar_size: u64,
) -> Result<(), DbErr> {
    db.execute_raw(RECORD_FINALIZED_SOURCE_NAR.bind([
        project.into(),
        content_hash.to_owned().into(),
        store_path.to_owned().into(),
        i64::try_from(nar_size).unwrap_or(i64::MAX).into(),
    ]))
    .await?;
    Ok(())
}

pub async fn find_finalized_source_nar<C: ConnectionTrait>(
    db: &C,
    project: Uuid,
    content_hash: &str,
) -> Result<Option<FinalizedSourceNar>, DbErr> {
    db.query_one_raw(
        FIND_FINALIZED_SOURCE_NAR.bind([project.into(), content_hash.to_owned().into()]),
    )
    .await?
    .map(|row| {
        Ok(FinalizedSourceNar {
            store_path: row.try_get("", "store_path")?,
            nar_size: u64::try_from(row.try_get::<i64>("", "nar_size")?).unwrap_or(0),
        })
    })
    .transpose()
}

/// Marks the record as used by a build request, so that the unused ones can be dropped.
pub async fn touch_finalized_source_nar<C: ConnectionTrait>(
    db: &C,
    project: Uuid,
    content_hash: &str,
) -> Result<(), DbErr> {
    db.execute_raw(
        TOUCH_FINALIZED_SOURCE_NAR.bind([project.into(), content_hash.to_owned().into()]),
    )
    .await?;
    Ok(())
}

/// Forgets a record whose NAR is no longer stored.
pub async fn delete_finalized_source_nar<C: ConnectionTrait>(
    db: &C,
    project: Uuid,
    content_hash: &str,
) -> Result<(), DbErr> {
    db.execute_raw(
        DELETE_FINALIZED_SOURCE_NAR.bind([project.into(), content_hash.to_owned().into()]),
    )
    .await?;
    Ok(())
}

/// Drops the records no build request used for `unused`; returns how many went.
pub async fn delete_finalized_source_nars_unused_for<C: ConnectionTrait>(
    db: &C,
    unused: Duration,
) -> Result<u64, DbErr> {
    let secs = i64::try_from(unused.as_secs()).unwrap_or(i64::MAX);
    Ok(db
        .execute_raw(DELETE_FINALIZED_SOURCE_NARS_UNUSED.bind([secs.into()]))
        .await?
        .rows_affected())
}
