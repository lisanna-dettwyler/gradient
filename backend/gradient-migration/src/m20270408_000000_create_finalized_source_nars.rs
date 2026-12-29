/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

//! A finalized source upload leaves its NAR's content hash and stored path behind per project,
//! so that a later build request of the same source skips the upload.

use sea_orm_migration::prelude::*;

const UP_STATEMENTS: &[&str] = &[
    "SET LOCAL lock_timeout = '5s'",
    "CREATE TABLE IF NOT EXISTS public.finalized_source_nars ( \
         project uuid NOT NULL, \
         content_hash text NOT NULL, \
         store_path text NOT NULL, \
         nar_size bigint NOT NULL, \
         finalized_at timestamp without time zone NOT NULL, \
         last_used_at timestamp without time zone NOT NULL, \
         PRIMARY KEY (project, content_hash) \
     )",
];

const DOWN_STATEMENTS: &[&str] = &[
    "SET LOCAL lock_timeout = '5s'",
    "DROP TABLE IF EXISTS public.finalized_source_nars",
];

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        run_all(manager, UP_STATEMENTS).await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        run_all(manager, DOWN_STATEMENTS).await
    }
}

async fn run_all(manager: &SchemaManager<'_>, statements: &[&str]) -> Result<(), DbErr> {
    for statement in statements {
        manager
            .get_connection()
            .execute_unprepared(statement)
            .await?;
    }
    Ok(())
}
