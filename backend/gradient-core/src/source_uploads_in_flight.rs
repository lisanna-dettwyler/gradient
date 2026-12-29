/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

//! Source uploads in progress, by project and NAR content hash. A CI fan-out starts dozens of
//! `gradient build` calls on one checkout at once, all under one API key; each packs the same
//! NAR. The first caller that asks for the hash claims it and uploads, the others see the upload
//! in flight, wait for its finalize and build from the recorded source. A caller is its account
//! plus the upload id it chose (with a nonce per call), so the steps under one key are told
//! apart. The registry is in memory per server instance, like the kept finalize replies: a
//! restart forgets it, and the callers upload.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use uuid::Uuid;

/// A caller that got "absent" sends its first chunk within seconds; a claim without one is a
/// caller that died or decided against the upload.
const CLAIMED_WITHOUT_CHUNK: Duration = Duration::from_secs(30);
/// The client sends a chunk again after 90 s without progress, so an upload idle for longer is
/// a client that died mid-upload.
const IDLE_BETWEEN_CHUNKS: Duration = Duration::from_secs(120);
/// A finalize takes the object store's bound (ten minutes to complete a multipart upload) at
/// most; a hash held longer belongs to a finalize that never reported its end.
const FINALIZING_AT_MOST: Duration = Duration::from_secs(15 * 60);

#[derive(Debug, Default)]
pub struct InFlightSourceUploads {
    uploads: Mutex<HashMap<(Uuid, String), InFlight>>,
    changed: Notify,
}

/// The caller of one source upload: its account (user, API key or exec job) and the upload id
/// it chose, `<hash>-<nonce>`, since the steps of a CI fan-out share one API key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    pub owner: Uuid,
    pub upload: String,
}

#[derive(Debug, Clone)]
struct InFlight {
    holder: Holder,
    stage: Stage,
    since: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Claimed,
    Uploading,
    Finalizing,
}

impl InFlight {
    fn expired(&self, now: Instant) -> bool {
        let limit = match self.stage {
            Stage::Claimed => CLAIMED_WITHOUT_CHUNK,
            Stage::Uploading => IDLE_BETWEEN_CHUNKS,
            Stage::Finalizing => FINALIZING_AT_MOST,
        };
        now.saturating_duration_since(self.since) > limit
    }
}

/// The answer to a claim: the caller uploads, or another caller's upload is in flight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Claim {
    Claimed,
    InFlight,
}

impl InFlightSourceUploads {
    /// Marks the source `hash` of `project` as in flight for `holder`, unless another caller's
    /// upload of it is in flight. A caller's own earlier claim is renewed.
    pub fn claim(&self, project: Uuid, hash: &str, holder: &Holder) -> Claim {
        self.claim_at(project, hash, holder, Instant::now())
    }

    fn claim_at(&self, project: Uuid, hash: &str, holder: &Holder, now: Instant) -> Claim {
        let mut uploads = self.lock();
        let key = (project, hash.to_owned());
        match uploads.get(&key) {
            Some(in_flight) if in_flight.holder != *holder && !in_flight.expired(now) => {
                Claim::InFlight
            }
            _ => {
                uploads.insert(
                    key,
                    InFlight {
                        holder: holder.clone(),
                        stage: Stage::Claimed,
                        since: now,
                    },
                );
                Claim::Claimed
            }
        }
    }

    /// A chunk of `holder`'s upload of `hash` arrived: the upload is in flight and alive.
    /// Another caller's live upload keeps the hash; this upload then runs beside it,
    /// unannounced.
    pub fn chunk_arrived(&self, project: Uuid, hash: &str, holder: &Holder) {
        self.advance(project, hash, holder, Stage::Uploading, Instant::now());
    }

    /// `holder` finalizes its upload of `hash`: the waiting callers get the recorded source
    /// when it ends well, or upload themselves after [`Self::ended`].
    pub fn finalizing(&self, project: Uuid, hash: &str, holder: &Holder) {
        self.advance(project, hash, holder, Stage::Finalizing, Instant::now());
    }

    fn advance(&self, project: Uuid, hash: &str, holder: &Holder, stage: Stage, now: Instant) {
        let mut uploads = self.lock();
        let key = (project, hash.to_owned());
        if let Some(in_flight) = uploads.get(&key)
            && in_flight.holder != *holder
            && !in_flight.expired(now)
        {
            return;
        }
        uploads.insert(
            key,
            InFlight {
                holder: holder.clone(),
                stage,
                since: now,
            },
        );
    }

    /// `holder`'s upload of `hash` ended, well or not: the callers waiting for it look at the
    /// recorded sources again.
    pub fn ended(&self, project: Uuid, hash: &str, holder: &Holder) {
        let mut uploads = self.lock();
        let key = (project, hash.to_owned());
        if uploads
            .get(&key)
            .is_some_and(|in_flight| in_flight.holder == *holder)
        {
            uploads.remove(&key);
        }
        drop(uploads);
        self.changed.notify_waiters();
    }

    /// Whether an upload of `hash` for `project` is in flight; expired ones are forgotten.
    pub fn is_in_flight(&self, project: Uuid, hash: &str) -> bool {
        self.is_in_flight_at(project, hash, Instant::now())
    }

    fn is_in_flight_at(&self, project: Uuid, hash: &str, now: Instant) -> bool {
        let mut uploads = self.lock();
        uploads.retain(|_, in_flight| !in_flight.expired(now));
        uploads.contains_key(&(project, hash.to_owned()))
    }

    /// Completes after the next [`Self::ended`]. Take it before reading the state, so that an
    /// end in between is not missed.
    pub fn changed(&self) -> Notified<'_> {
        self.changed.notified()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<(Uuid, String), InFlight>> {
        self.uploads.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn project() -> Uuid {
        Uuid::from_u128(1)
    }

    /// The first step of a CI fan-out: the shared API key and its own upload id.
    fn first() -> Holder {
        Holder {
            owner: Uuid::from_u128(10),
            upload: format!("{HASH}-first"),
        }
    }

    /// The second step under the same key, with another nonce.
    fn second() -> Holder {
        Holder {
            owner: Uuid::from_u128(10),
            upload: format!("{HASH}-second"),
        }
    }

    #[test]
    fn the_first_caller_claims_the_hash_and_the_second_sees_it_in_flight() {
        let uploads = InFlightSourceUploads::default();
        assert!(!uploads.is_in_flight(project(), HASH));
        assert_eq!(uploads.claim(project(), HASH, &first()), Claim::Claimed);
        assert_eq!(uploads.claim(project(), HASH, &second()), Claim::InFlight);
        assert_eq!(
            uploads.claim(project(), HASH, &first()),
            Claim::Claimed,
            "a caller renews its own claim"
        );
        assert!(uploads.is_in_flight(project(), HASH));
    }

    #[test]
    fn the_same_upload_id_under_another_account_is_another_caller() {
        let uploads = InFlightSourceUploads::default();
        uploads.claim(project(), HASH, &first());
        let other_account = Holder {
            owner: Uuid::from_u128(11),
            ..first()
        };
        assert_eq!(
            uploads.claim(project(), HASH, &other_account),
            Claim::InFlight
        );
    }

    #[test]
    fn the_hash_is_scoped_to_the_project() {
        let uploads = InFlightSourceUploads::default();
        assert_eq!(uploads.claim(project(), HASH, &first()), Claim::Claimed);
        assert_eq!(
            uploads.claim(Uuid::from_u128(2), HASH, &second()),
            Claim::Claimed
        );
    }

    #[test]
    fn an_upload_that_ended_frees_the_hash() {
        let uploads = InFlightSourceUploads::default();
        uploads.claim(project(), HASH, &first());
        uploads.chunk_arrived(project(), HASH, &first());
        uploads.finalizing(project(), HASH, &first());
        uploads.ended(project(), HASH, &second());
        assert!(
            uploads.is_in_flight(project(), HASH),
            "another caller cannot end it"
        );
        uploads.ended(project(), HASH, &first());
        assert!(!uploads.is_in_flight(project(), HASH));
        assert_eq!(uploads.claim(project(), HASH, &second()), Claim::Claimed);
    }

    #[test]
    fn a_claim_without_a_chunk_expires_sooner_than_an_upload_between_chunks() {
        let uploads = InFlightSourceUploads::default();
        let start = Instant::now();
        uploads.claim_at(project(), HASH, &first(), start);
        assert!(uploads.is_in_flight_at(project(), HASH, start + Duration::from_secs(29)));
        assert!(!uploads.is_in_flight_at(project(), HASH, start + Duration::from_secs(31)));

        uploads.claim_at(project(), HASH, &first(), start);
        uploads.advance(project(), HASH, &first(), Stage::Uploading, start);
        assert!(uploads.is_in_flight_at(project(), HASH, start + Duration::from_secs(119)));
        assert!(!uploads.is_in_flight_at(project(), HASH, start + Duration::from_secs(121)));
        assert_eq!(
            uploads.claim_at(project(), HASH, &second(), start + Duration::from_secs(121)),
            Claim::Claimed
        );
    }

    #[test]
    fn a_dead_uploader_loses_the_hash_to_the_next_chunk_or_claim() {
        let uploads = InFlightSourceUploads::default();
        let start = Instant::now();
        uploads.advance(project(), HASH, &first(), Stage::Uploading, start);
        let later = start + Duration::from_secs(200);
        uploads.advance(project(), HASH, &second(), Stage::Uploading, later);
        assert_eq!(
            uploads.claim_at(project(), HASH, &first(), later),
            Claim::InFlight,
            "the second caller's upload holds the hash now"
        );
    }

    #[test]
    fn a_finalize_that_never_reported_its_end_expires() {
        let uploads = InFlightSourceUploads::default();
        let start = Instant::now();
        uploads.advance(project(), HASH, &first(), Stage::Finalizing, start);
        assert!(uploads.is_in_flight_at(project(), HASH, start + Duration::from_secs(14 * 60)));
        assert!(!uploads.is_in_flight_at(project(), HASH, start + Duration::from_secs(16 * 60)));
    }

    #[tokio::test]
    async fn a_waiter_wakes_when_the_upload_ends() {
        let uploads = InFlightSourceUploads::default();
        uploads.claim(project(), HASH, &first());
        let waiter = async {
            let changed = uploads.changed();
            assert!(uploads.is_in_flight(project(), HASH));
            changed.await;
            uploads.is_in_flight(project(), HASH)
        };
        let ender = async {
            tokio::task::yield_now().await;
            uploads.ended(project(), HASH, &first());
        };
        let (still_in_flight, ()) = tokio::join!(waiter, ender);
        assert!(!still_in_flight);
    }
}
