//! The bootstrap node founds a cluster only when every peer answered that it has none.

#[cfg(test)]
mod join {
    //! A `cfg(test)` module, so helpers may unwrap.

    use std::collections::BTreeSet;
    use std::collections::VecDeque;
    use std::io;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use raftor_domain::BoxFuture;
    use raftor_domain::Uuid;
    use raftor_domain::control::Admission;
    use raftor_domain::control::ControlNode;
    use raftor_domain::control::ControlState;
    use raftor_domain::control::ControlView;
    use raftor_domain::control::LeaderView;
    use raftor_domain::control::NodeId;
    use raftor_domain::control::Settings;
    use raftor_membership::Discovery;
    use raftor_membership::PeerClient;
    use raftor_membership::Startup;
    use raftor_membership::join_or_bootstrap;
    use raftor_rt::TokioRuntime;

    /// The Cluster Id the live cluster runs under.
    const LIVE: Uuid = Uuid::from_u128(7);

    /// Answers each round from a script, then the last answer forever.
    struct Scripted<T>(Mutex<VecDeque<T>>);

    impl<T: Clone> Scripted<T> {
        /// Answers `script` in order.
        fn new(script: impl IntoIterator<Item = T>) -> Self {
            Self(Mutex::new(script.into_iter().collect()))
        }

        /// The next answer; the last one stays.
        fn next(&self) -> T {
            let mut script = self.0.lock().unwrap();
            if script.len() > 1 {
                script.pop_front().unwrap()
            } else {
                script.front().unwrap().clone()
            }
        }
    }

    /// Discovery that fails while its script says `None`.
    struct FlakyDiscovery(Scripted<Option<Vec<String>>>);

    impl Discovery for FlakyDiscovery {
        fn peers(&self) -> BoxFuture<'_, io::Result<Vec<String>>> {
            let peers = self.0.next().ok_or_else(|| io::Error::other("DNS down"));
            Box::pin(async move { peers })
        }
    }

    /// Peer `fresh` has no cluster; peer `live` answers from its script, and admits or
    /// refuses each `Join` from its own.
    struct Peers {
        /// The answers of `live` to `ClusterId`.
        live: Scripted<Result<Option<Uuid>, &'static str>>,
        /// Whether `live` admits each `Join`.
        admits: Scripted<bool>,
    }

    impl PeerClient for Peers {
        fn cluster_id<'a>(&'a self, peer: &'a str) -> BoxFuture<'a, io::Result<Option<Uuid>>> {
            let answer = match peer {
                "live" => self.live.next().map_err(io::Error::other),
                _ => Ok(None),
            };
            Box::pin(async move { answer })
        }

        fn join<'a>(
            &'a self,
            _peer: &'a str,
            _node: NodeId,
            _addr: &'a str,
            _ephemeral: bool,
        ) -> BoxFuture<'a, io::Result<Admission>> {
            let admitted = self.admits.next();
            Box::pin(async move {
                if admitted {
                    Ok(Admission::Admitted)
                } else {
                    Err(io::Error::other("electing a leader"))
                }
            })
        }

        fn drain<'a>(
            &'a self,
            _peer: &'a str,
            _node: NodeId,
        ) -> BoxFuture<'a, io::Result<Admission>> {
            Box::pin(async { Err(io::Error::other("unused")) })
        }
    }

    /// A local node that is no member yet and records whether it founded a cluster.
    #[derive(Default)]
    struct Local {
        /// Whether `found` was called.
        founded: AtomicBool,
    }

    /// The error of every method the join path does not call.
    fn unused<T: Send + 'static>() -> BoxFuture<'static, io::Result<T>> {
        Box::pin(async { Err(io::Error::other("unused")) })
    }

    impl ControlView for Local {
        fn current(&self) -> Arc<ControlState> {
            Arc::default()
        }

        fn applied_past(&self, _index: u64) -> BoxFuture<'_, Arc<ControlState>> {
            Box::pin(async { Arc::default() })
        }
    }

    impl ControlNode for Local {
        fn is_member(&self) -> BoxFuture<'_, io::Result<bool>> {
            Box::pin(async { Ok(false) })
        }

        fn found(
            &self,
            _node: NodeId,
            _addr: String,
            _cluster_id: Uuid,
            _settings: Settings,
        ) -> BoxFuture<'_, io::Result<()>> {
            self.founded.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }

        fn admit(&self, _: NodeId, _: String, _: bool) -> BoxFuture<'_, io::Result<Admission>> {
            unused()
        }

        fn drain(&self, _: NodeId) -> BoxFuture<'_, io::Result<Admission>> {
            unused()
        }

        fn serve(
            &self,
            _: NodeId,
            _: raftor_domain::InterfaceId,
            _: raftor_domain::control::Versions,
        ) -> BoxFuture<'_, io::Result<Admission>> {
            unused()
        }

        fn code(
            &self,
            _: NodeId,
            _: raftor_domain::GrainTypeId,
            _: Option<raftor_domain::control::CodeDigest>,
        ) -> BoxFuture<'_, io::Result<Admission>> {
            unused()
        }

        fn renew(&self, _: NodeId, _: u64) -> BoxFuture<'_, io::Result<Admission>> {
            unused()
        }

        fn remove(&self, _: NodeId) -> BoxFuture<'_, io::Result<()>> {
            unused()
        }

        fn leader_view(&self) -> Option<LeaderView> {
            None
        }

        fn set_voters(&self, _: BTreeSet<NodeId>) -> BoxFuture<'_, io::Result<()>> {
            unused()
        }

        fn declare_dead(&self, _: NodeId) -> BoxFuture<'_, io::Result<()>> {
            unused()
        }

        fn assign(&self, _: u64, _: NodeId) -> BoxFuture<'_, io::Result<()>> {
            unused()
        }

        fn split(&self, _: u64) -> BoxFuture<'_, io::Result<()>> {
            unused()
        }

        fn begin_handoff(&self, _: u64, _: NodeId) -> BoxFuture<'_, io::Result<()>> {
            unused()
        }

        fn complete_handoff(&self, _: u64) -> BoxFuture<'_, io::Result<()>> {
            unused()
        }
    }

    /// The bootstrap node, run until it is a member: it joins or founds.
    async fn bootstrap(discovery: &FlakyDiscovery, peers: &Peers) -> bool {
        let startup = Startup {
            node: NodeId(1),
            addr: "self".to_owned(),
            bootstrap: Some(Settings { voters: 3 }),
            ephemeral: false,
        };
        let local = Local::default();
        let runtime = TokioRuntime::new();
        join_or_bootstrap(&startup, discovery, peers, &local, &runtime)
            .await
            .unwrap();
        local.founded.load(Ordering::SeqCst)
    }

    /// Discovery that fails for a round founds nothing: the next round finds the cluster.
    #[tokio::test]
    async fn failed_discovery_founds_no_cluster() {
        let discovery = FlakyDiscovery(Scripted::new([None, Some(vec!["live".to_owned()])]));
        let peers = Peers {
            live: Scripted::new([Ok(Some(LIVE))]),
            admits: Scripted::new([true]),
        };

        assert!(
            !bootstrap(&discovery, &peers).await,
            "founded a second cluster"
        );
    }

    /// A peer that does not answer may run the cluster: no round founds while it fails.
    #[tokio::test]
    async fn an_unreachable_peer_founds_no_cluster() {
        let peers = vec!["fresh".to_owned(), "live".to_owned()];
        let discovery = FlakyDiscovery(Scripted::new([Some(peers)]));
        let peers = Peers {
            live: Scripted::new([Err("TLS failed"), Err("TLS failed"), Ok(Some(LIVE))]),
            admits: Scripted::new([true]),
        };

        assert!(
            !bootstrap(&discovery, &peers).await,
            "founded a second cluster"
        );
    }

    /// Peers that all answer without a cluster let the bootstrap node found one.
    #[tokio::test]
    async fn clusterless_peers_let_it_found() {
        let peers = vec!["fresh".to_owned(), "live".to_owned()];
        let discovery = FlakyDiscovery(Scripted::new([Some(peers)]));
        let peers = Peers {
            live: Scripted::new([Ok(None)]),
            admits: Scripted::new([true]),
        };

        assert!(bootstrap(&discovery, &peers).await, "founded no cluster");
    }

    /// A peer that reports a cluster but refuses the join for a while still means a live
    /// cluster: no round founds, even with a clusterless peer beside it, and the node joins
    /// once it is admitted.
    #[tokio::test]
    async fn a_refused_join_founds_no_cluster() {
        let peers = vec!["live".to_owned(), "fresh".to_owned()];
        let discovery = FlakyDiscovery(Scripted::new([Some(peers)]));
        let peers = Peers {
            live: Scripted::new([Ok(Some(LIVE))]),
            admits: Scripted::new([false, false, true]),
        };

        assert!(
            !bootstrap(&discovery, &peers).await,
            "founded a second cluster"
        );
    }
}
