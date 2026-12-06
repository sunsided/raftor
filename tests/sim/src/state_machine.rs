// SPDX-FileCopyrightText: Databend Labs and openraft contributors
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Adapted from openraft v0.10.2, stores/memstore/src/lib.rs (https://github.com/databendlabs/openraft):
// only the state machine, generic test hooks removed, `BTreeMap` instead of `HashMap` so that
// snapshots are byte-for-byte reproducible.

//! An in-memory key-value state machine for the simulation's type config.

use std::collections::BTreeMap;
use std::io;
use std::io::Cursor;
use std::sync::Arc;
use std::sync::Mutex;

use futures_util::Stream;
use futures_util::TryStreamExt;
use openraft::EntryPayload;
use openraft::OptionalSend;
use openraft::alias::LogIdOf;
use openraft::alias::SnapshotMetaOf;
use openraft::alias::SnapshotOf;
use openraft::alias::StoredMembershipOf;
use openraft::storage::EntryResponder;
use openraft::storage::RaftSnapshotBuilder;
use openraft::storage::RaftStateMachine;
use openraft_memstore::ClientResponse;
use serde::Deserialize;
use serde::Serialize;

use crate::TypeConfig;

/// What the state machine holds; also the snapshot format.
#[derive(Serialize, Deserialize, Debug, Default, Clone)]
struct Data {
    /// The last log entry applied.
    last_applied_log: Option<LogIdOf<TypeConfig>>,
    /// The last membership applied.
    last_membership: StoredMembershipOf<TypeConfig>,
    /// Each client's latest status.
    client_status: BTreeMap<String, String>,
}

/// The latest snapshot: metadata and the JSON encoding of [`Data`].
struct StoredSnapshot {
    /// What the snapshot covers.
    meta: SnapshotMetaOf<TypeConfig>,
    /// JSON of [`Data`].
    data: Vec<u8>,
}

/// An in-memory key-value state machine: each request sets a client's status.
#[derive(Default)]
pub struct KvStateMachine {
    /// The applied state.
    data: Mutex<Data>,
    /// The latest snapshot built or installed.
    snapshot: Mutex<Option<StoredSnapshot>>,
}

impl KvStateMachine {
    /// Each client's latest status.
    ///
    /// # Panics
    ///
    /// Panics if a thread panicked while it held the state.
    pub fn client_status(&self) -> BTreeMap<String, String> {
        self.data.lock().unwrap().client_status.clone()
    }

    /// The last log id applied, if any.
    ///
    /// # Panics
    ///
    /// Panics if a thread panicked while it held the state.
    pub fn last_applied(&self) -> Option<LogIdOf<TypeConfig>> {
        self.data.lock().unwrap().last_applied_log
    }

    /// Apply one entry and return its response.
    fn apply_entry(data: &mut Data, entry: openraft::alias::EntryOf<TypeConfig>) -> ClientResponse {
        data.last_applied_log = Some(entry.log_id);
        match entry.payload {
            EntryPayload::Blank => ClientResponse(None),
            EntryPayload::Normal(request) => {
                ClientResponse(data.client_status.insert(request.client, request.status))
            }
            EntryPayload::Membership(membership) => {
                data.last_membership =
                    StoredMembershipOf::<TypeConfig>::new(Some(entry.log_id), membership);
                ClientResponse(None)
            }
        }
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's traits are async, while this state machine is in memory"
)]
impl RaftSnapshotBuilder<TypeConfig> for Arc<KvStateMachine> {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<TypeConfig, Cursor<Vec<u8>>>, io::Error> {
        let (bytes, meta) = {
            let data = self.data.lock().unwrap();
            let bytes = serde_json::to_vec(&*data).map_err(io::Error::other)?;
            let meta = SnapshotMetaOf::<TypeConfig> {
                last_log_id: data.last_applied_log,
                last_membership: data.last_membership.clone(),
            };
            (bytes, meta)
        };

        *self.snapshot.lock().unwrap() = Some(StoredSnapshot {
            meta: meta.clone(),
            data: bytes.clone(),
        });

        Ok(SnapshotOf::<TypeConfig, Cursor<Vec<u8>>> {
            meta,
            snapshot: Cursor::new(bytes),
        })
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "openraft's traits are async, while this state machine is in memory"
)]
impl RaftStateMachine<TypeConfig> for Arc<KvStateMachine> {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let data = self.data.lock().unwrap();
        Ok((data.last_applied_log, data.last_membership.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> Result<(), io::Error>
    where
        S: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let response = KvStateMachine::apply_entry(&mut self.data.lock().unwrap(), entry);
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let bytes = snapshot.into_inner();
        let data: Data = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        *self.data.lock().unwrap() = data;
        *self.snapshot.lock().unwrap() = Some(StoredSnapshot {
            meta: meta.clone(),
            data: bytes,
        });
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, Self::SnapshotData>>, io::Error> {
        Ok(self
            .snapshot
            .lock()
            .unwrap()
            .as_ref()
            .map(|snapshot| SnapshotOf::<TypeConfig, Self::SnapshotData> {
                meta: snapshot.meta.clone(),
                snapshot: Cursor::new(snapshot.data.clone()),
            }))
    }
}
