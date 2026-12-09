//! A router resolves grains to their Shard Owner and Epoch, and a refresh waits for the
//! table version a receiver reported. A sender retries a stale route once, and a receiver
//! admits only requests whose route matches its table.

#[cfg(test)]
mod routing {
    //! A `cfg(test)` module, so helpers may unwrap.

    use std::sync::Arc;
    use std::time::Duration;

    use raftor_domain::BoxFuture;
    use raftor_domain::CallChain;
    use raftor_domain::CallError;
    use raftor_domain::Epoch;
    use raftor_domain::GrainId;
    use raftor_domain::GrainKey;
    use raftor_domain::GrainTypeId;
    use raftor_domain::InterfaceId;
    use raftor_domain::MethodId;
    use raftor_domain::Uuid;
    use raftor_domain::control::Command;
    use raftor_domain::control::ControlState;
    use raftor_domain::control::ControlView;
    use raftor_domain::control::NodeId;
    use raftor_domain::control::Settings;
    use raftor_domain::control::Versions;
    use raftor_domain::remote::Remote;
    use raftor_domain::remote::RemoteCall;
    use raftor_domain::remote::Request;
    use raftor_domain::remote::Response;
    use raftor_domain::remote::Transport;
    use raftor_routing::Inbound;
    use raftor_routing::ONE_WAY_WAIT;
    use raftor_routing::Outbound;
    use raftor_routing::Placements;
    use raftor_routing::REFUSALS;
    use raftor_routing::Route;
    use raftor_routing::Router;
    use raftor_rt::SimRuntime;
    use std::collections::HashMap;
    use std::sync::Mutex;

    use raftor_domain::remote::MIGRATED;
    use raftor_domain::remote::Op;
    use raftor_domain::remote::Placement;
    use raftor_rt::MonotonicClock as _;
    use tokio::sync::watch;

    /// A control view whose state the test sets.
    struct View(watch::Sender<Arc<ControlState>>);

    impl ControlView for View {
        fn current(&self) -> Arc<ControlState> {
            self.0.borrow().clone()
        }

        fn applied_past(&self, index: u64) -> BoxFuture<'_, Arc<ControlState>> {
            let mut changes = self.0.subscribe();
            Box::pin(async move {
                changes
                    .wait_for(|state| state.last_applied() > index)
                    .await
                    .unwrap()
                    .clone()
            })
        }
    }

    /// A cluster that node 1 founded at index 1 and node 2 joined at index 2.
    fn founded() -> ControlState {
        let mut state = ControlState::default();
        let bootstrap = Command::Bootstrap {
            cluster_id: Uuid::from_u128(1),
            node: NodeId(1),
            settings: Settings { voters: 1 },
        };
        state.apply(1, bootstrap).unwrap();
        state.apply(2, Command::Join { node: NodeId(2) }).unwrap();
        state
    }

    /// Some grain.
    fn grain() -> GrainId {
        GrainId::new(GrainTypeId(7), GrainKey::from_u64(42))
    }

    /// Before bootstrap there is no route.
    #[test]
    fn no_route_before_bootstrap() {
        let view = Arc::new(View(watch::Sender::new(Arc::default())));

        assert_eq!(Router::new(view).route(&grain()), None);
    }

    /// The route names the shard's owner and Epoch and the table version it came from.
    #[test]
    fn route_names_owner_and_epoch() {
        let state = founded();
        let shard = state.shard_of(&grain()).unwrap().first;
        let router = Router::new(Arc::new(View(watch::Sender::new(Arc::new(state)))));

        assert_eq!(
            router.route(&grain()),
            Some(Route {
                owner: NodeId(1),
                shard,
                epoch: Epoch(1),
                assigned: Epoch(1),
                table_version: 2,
                moving_to: None,
            })
        );
    }

    /// A refresh to a version the node has not applied waits for it and returns the new
    /// owner.
    #[tokio::test(start_paused = true)]
    async fn refresh_waits_for_the_reported_version() {
        let state = founded();
        let shard = state.shard_of(&grain()).unwrap().first;
        let view = Arc::new(View(watch::Sender::new(Arc::new(state.clone()))));
        let router = Router::new(view.clone());

        let refreshed = tokio::spawn({
            let router = router.clone();
            async move { router.refresh(&grain(), 3).await }
        });
        // The paused clock advances only once every task is idle, so the refresh has run up
        // to its wait by the time this sleep returns.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !refreshed.is_finished(),
            "returned before version 3 was applied"
        );

        let mut moved = state;
        moved
            .apply(
                3,
                Command::Assign {
                    shard,
                    owner: NodeId(2),
                },
            )
            .unwrap();
        view.0.send_replace(Arc::new(moved));

        let route = refreshed.await.unwrap().unwrap();
        assert_eq!(
            (route.owner, route.epoch, route.table_version),
            (NodeId(2), Epoch(3), 3)
        );
    }

    /// A refresh to a version the node already has returns at once.
    #[tokio::test(start_paused = true)]
    async fn refresh_to_a_known_version_returns_at_once() {
        let router = Router::new(Arc::new(View(watch::Sender::new(Arc::new(founded())))));

        assert_eq!(router.refresh(&grain(), 2).await, router.route(&grain()));
    }

    /// `state` with the grain's shard moved to `owner` at index 3, as version 3.
    fn moved(state: &ControlState, owner: u64) -> ControlState {
        let shard = state.shard_of(&grain()).unwrap().first;
        let mut moved = state.clone();
        moved
            .apply(
                3,
                Command::Assign {
                    shard,
                    owner: NodeId(owner),
                },
            )
            .unwrap();
        moved
    }

    /// A call to [`grain`] with `timeout` left.
    fn call(timeout: Option<Duration>) -> RemoteCall {
        RemoteCall {
            grain: grain(),
            interface: InterfaceId(1),
            version: 1,
            method: MethodId(1),
            args: Vec::new(),
            chain: CallChain::root(),
            timeout,
        }
    }

    /// The request `call` makes along `route`.
    fn request(route: Route, timeout: Option<Duration>) -> Request {
        Request {
            call: call(timeout),
            shard: route.shard,
            epoch: route.epoch,
            table_version: route.table_version,
            from: NodeId(9),
            granted: false,
            generation: 0,
            op: raftor_domain::remote::Op::Call,
        }
    }

    /// A transport that records every send and answers with `answer`, given the number of
    /// sends before.
    struct Scripted {
        /// Each send: the node and the request's table version and Epoch.
        sends: Mutex<Vec<(NodeId, u64, Epoch)>>,
        /// The answer to the send with the given index.
        answer: Box<dyn Fn(usize) -> Response + Send + Sync>,
    }

    impl Transport for Scripted {
        fn send(
            &self,
            to: NodeId,
            request: Request,
        ) -> BoxFuture<'static, Result<Response, CallError>> {
            let mut sends = self.sends.lock().unwrap();
            let answer = (self.answer)(sends.len());
            sends.push((to, request.table_version, request.epoch));
            Box::pin(std::future::ready(Ok(answer)))
        }
    }

    /// A stale route draws one rejection; the sender waits for the receiver's table version
    /// and its retry along the new route succeeds (AC-2).
    #[tokio::test(start_paused = true)]
    async fn stale_route_is_retried_once() {
        let state = founded();
        let view = Arc::new(View(watch::Sender::new(Arc::new(state.clone()))));
        let newer = moved(&state, 2);
        let transport = Arc::new(Scripted {
            sends: Mutex::default(),
            answer: Box::new({
                let view = Arc::clone(&view);
                move |index| {
                    if index == 0 {
                        // The receiver knows version 3; this node applies it shortly after.
                        view.0.send_replace(Arc::new(newer.clone()));
                        Response::Stale { table_version: 3 }
                    } else {
                        Response::Reply(b"done".to_vec())
                    }
                }
            }),
        });
        let outbound = Outbound::new(Router::new(view), NodeId(9), transport.clone());

        assert_eq!(outbound.call(call(None)).await, Ok(b"done".to_vec()));
        assert_eq!(
            *transport.sends.lock().unwrap(),
            [(NodeId(1), 2, Epoch(1)), (NodeId(2), 3, Epoch(3))]
        );
    }

    /// A request rejected twice is not sent a third time; the call is unavailable (AC-3).
    #[tokio::test(start_paused = true)]
    async fn second_rejection_is_unavailable() {
        let view = Arc::new(View(watch::Sender::new(Arc::new(founded()))));
        let transport = Arc::new(Scripted {
            sends: Mutex::default(),
            answer: Box::new(|_| Response::Stale { table_version: 2 }),
        });
        let outbound = Outbound::new(Router::new(view), NodeId(9), transport.clone());

        assert_eq!(outbound.call(call(None)).await, Err(CallError::Unavailable));
        assert_eq!(transport.sends.lock().unwrap().len(), 2);
    }

    /// A call of an interface version the owner does not accept fails before it is sent;
    /// one it accepts, or to an owner that stated nothing, is sent (issue #123).
    #[tokio::test(start_paused = true)]
    async fn a_version_the_owner_refuses_is_not_sent() {
        let mut state = founded();
        let serve = Command::Serve {
            node: NodeId(1),
            interface: InterfaceId(1),
            versions: Versions { min: 2, max: 3 },
        };
        let unstated = state.clone();
        state.apply(3, serve).unwrap();
        let transport = Arc::new(Scripted {
            sends: Mutex::default(),
            answer: Box::new(|_| Response::Reply(b"done".to_vec())),
        });
        let outbound = |state: &ControlState| {
            let view = Arc::new(View(watch::Sender::new(Arc::new(state.clone()))));
            Outbound::new(Router::new(view), NodeId(9), transport.clone())
        };

        let old = call(None);
        assert_eq!(
            outbound(&state).call(old.clone()).await,
            Err(CallError::VersionMismatch)
        );
        assert!(transport.sends.lock().unwrap().is_empty());

        let new = RemoteCall {
            version: 2,
            ..old.clone()
        };
        assert_eq!(outbound(&state).call(new).await, Ok(b"done".to_vec()));
        assert_eq!(outbound(&unstated).call(old).await, Ok(b"done".to_vec()));
        assert_eq!(transport.sends.lock().unwrap().len(), 2);
    }

    /// An outbound path for node 9 over `view`, where grains of [`grain`]'s type prefer
    /// their caller's node, sending through `transport`.
    fn placing_outbound(view: Arc<View>, transport: Arc<Scripted>) -> Outbound {
        let runtime = Arc::new(SimRuntime::new(1));
        let types = HashMap::from([(grain().type_id, Placement::PreferLocal)]);
        let placements = Placements::new(types, Duration::ZERO, None, runtime);
        Outbound::new(Router::placing(view, placements), NodeId(9), transport)
    }

    /// The nodes the sends of `transport` went to.
    fn destinations(transport: &Scripted) -> Vec<u64> {
        let sends = transport.sends.lock().unwrap();
        sends.iter().map(|(node, ..)| node.0).collect()
    }

    /// A caller remembers where the owner placed a grain, and sends its next call there
    /// directly, with the table version it learned the placement under (issue #141).
    #[tokio::test(start_paused = true)]
    async fn a_caller_sends_straight_to_the_placed_node() {
        let state = founded();
        let view = Arc::new(View(watch::Sender::new(Arc::new(state.clone()))));
        let transport = Arc::new(Scripted {
            sends: Mutex::default(),
            answer: Box::new(|index| match index {
                0 => Response::Placed {
                    node: NodeId(2),
                    generation: 1,
                },
                _ => Response::Reply(b"done".to_vec()),
            }),
        });
        let outbound = placing_outbound(Arc::clone(&view), Arc::clone(&transport));

        assert_eq!(outbound.call(call(None)).await, Ok(b"done".to_vec()));
        let mut newer = state;
        newer.apply(3, Command::Join { node: NodeId(3) }).unwrap();
        view.0.send_replace(Arc::new(newer));
        assert_eq!(outbound.call(call(None)).await, Ok(b"done".to_vec()));

        assert_eq!(
            destinations(&transport),
            [1, 2, 2],
            "one send for the second call"
        );
        let learned_at = transport.sends.lock().unwrap()[2].1;
        assert_eq!(
            learned_at, 2,
            "the table version the placement was learned under"
        );
    }

    /// A caller whose remembered node no longer runs the grain asks the owner again, and
    /// the call runs where the owner placed it now.
    #[tokio::test(start_paused = true)]
    async fn a_stale_hint_falls_back_to_the_owner() {
        let view = Arc::new(View(watch::Sender::new(Arc::new(founded()))));
        let transport = Arc::new(Scripted {
            sends: Mutex::default(),
            answer: Box::new(|index| match index {
                0 => Response::Placed {
                    node: NodeId(2),
                    generation: 1,
                },
                2 => Response::Stale { table_version: 2 },
                3 => Response::Placed {
                    node: NodeId(1),
                    generation: 2,
                },
                _ => Response::Reply(b"done".to_vec()),
            }),
        });
        let outbound = placing_outbound(view, Arc::clone(&transport));

        assert_eq!(outbound.call(call(None)).await, Ok(b"done".to_vec()));
        assert_eq!(outbound.call(call(None)).await, Ok(b"done".to_vec()));
        assert_eq!(destinations(&transport), [1, 2, 2, 1, 1]);
    }

    /// A transport on which the owner, node 1, places the grain on node 2 under a new
    /// generation at every ask, and node 2 refuses every granted call.
    #[derive(Default)]
    struct Refusing {
        /// Each send: the node, whether it was granted, and its generation.
        sends: Mutex<Vec<(u64, bool, u64)>>,
    }

    impl Transport for Refusing {
        fn send(
            &self,
            to: NodeId,
            request: Request,
        ) -> BoxFuture<'static, Result<Response, CallError>> {
            let mut sends = self.sends.lock().unwrap();
            sends.push((to.0, request.granted, request.generation));
            let answer = if request.granted {
                Response::Stale { table_version: 2 }
            } else {
                let generation = u64::try_from(sends.len()).unwrap();
                Response::Placed {
                    node: NodeId(2),
                    generation,
                }
            };
            Box::pin(std::future::ready(Ok(answer)))
        }
    }

    /// A caller whose granted call is refused asks the owner again and names the refused
    /// generation, at most [`REFUSALS`] times; the next refusal fails the call (issue #141).
    #[tokio::test(start_paused = true)]
    async fn a_refused_call_asks_the_owner_again_three_times() {
        let view = Arc::new(View(watch::Sender::new(Arc::new(founded()))));
        let transport = Arc::new(Refusing::default());
        let runtime = Arc::new(SimRuntime::new(1));
        let types = HashMap::from([(grain().type_id, Placement::PreferLocal)]);
        let placements = Placements::new(types, Duration::ZERO, None, runtime);
        let outbound = Outbound::new(
            Router::placing(view, placements),
            NodeId(9),
            transport.clone(),
        );

        assert_eq!(outbound.call(call(None)).await, Err(CallError::Unavailable));
        assert_eq!(REFUSALS, 3);
        assert_eq!(
            *transport.sends.lock().unwrap(),
            [
                (1, false, 0),
                (2, true, 1),
                (1, false, 1),
                (2, true, 3),
                (1, false, 3),
                (2, true, 5),
                (1, false, 5),
                (2, true, 7),
            ],
            "each ask names the generation refused before it"
        );
    }

    /// An inbound check over `state` for node `local`.
    fn inbound(state: ControlState, local: u64) -> (Inbound, Arc<View>) {
        let view = Arc::new(View(watch::Sender::new(Arc::new(state))));
        let runtime = Arc::new(SimRuntime::new(1));
        (
            Inbound::new(Router::new(view.clone()), NodeId(local), runtime),
            view,
        )
    }

    /// An inbound check over `state` for node `local`, where grains of [`grain`]'s type
    /// prefer their caller's node, the owner waits `wait`, and node `local` drew
    /// `incarnation` if any.
    fn placing(
        state: ControlState,
        local: u64,
        wait: Duration,
        incarnation: Option<u64>,
    ) -> (Inbound, Arc<View>) {
        let view = Arc::new(View(watch::Sender::new(Arc::new(state))));
        let runtime = Arc::new(SimRuntime::new(1));
        let types = HashMap::from([(grain().type_id, Placement::PreferLocal)]);
        let placements = Placements::new(types, wait, incarnation, runtime.clone());
        let router = Router::placing(view.clone(), placements);
        (Inbound::new(router, NodeId(local), runtime), view)
    }

    /// The request from node 2 to [`grain`] along its route in `state`, with `timeout`
    /// left.
    fn from_two(state: &ControlState, timeout: Duration, granted: bool) -> Request {
        let route = Router::new(Arc::new(View(watch::Sender::new(Arc::new(state.clone())))))
            .route(&grain())
            .unwrap();
        Request {
            from: NodeId(2),
            granted,
            ..request(route, Some(timeout))
        }
    }

    /// The owner holds a call until the wait after the shard's Epoch has passed, then
    /// places the grain on the caller; a call with less time left than the wait is
    /// answered stale.
    #[tokio::test(start_paused = true)]
    async fn the_owner_places_after_the_wait() {
        let state = founded();
        let (owner, _view) = placing(state.clone(), 1, Duration::from_secs(5), None);
        let clock = SimRuntime::new(1);

        let start = clock.read();
        let answer = owner
            .admit(&from_two(&state, Duration::from_secs(1), false))
            .await;
        assert_eq!(answer, Err(Response::Stale { table_version: 2 }));

        let answer = owner
            .admit(&from_two(&state, Duration::from_secs(10), false))
            .await;
        assert_eq!(
            answer,
            Err(Response::Placed {
                node: NodeId(2),
                generation: 1,
            })
        );
        let took = clock.read().duration_since(start);
        assert_eq!(
            took,
            Duration::from_secs(5),
            "the wait started at the first call"
        );
    }

    /// A call that names the placement its host refused places the grain anew on that
    /// host, under a new generation; one that names another generation, or none, gets the
    /// directory's current entry (issue #141).
    #[tokio::test(start_paused = true)]
    async fn a_refused_placement_is_placed_anew_on_its_host() {
        let state = founded();
        let (owner, _view) = placing(state.clone(), 1, Duration::ZERO, None);
        let ask = |refused| Request {
            generation: refused,
            ..from_two(&state, Duration::from_secs(1), false)
        };
        let placed = |generation| {
            Err(Response::Placed {
                node: NodeId(2),
                generation,
            })
        };

        assert_eq!(owner.admit(&ask(0)).await, placed(1));
        assert_eq!(owner.admit(&ask(0)).await, placed(1), "no refusal named");
        assert_eq!(owner.admit(&ask(1)).await, placed(2), "placed anew");
        assert_eq!(owner.admit(&ask(1)).await, placed(2), "an old refusal");
    }

    /// A restarted owner holds a call until it applied its renewal; that renewal gives the
    /// shard a new Epoch, so the call is answered stale for the caller to follow.
    #[tokio::test(start_paused = true)]
    async fn a_restarted_owner_holds_calls_until_renewed() {
        let state = founded();
        let (owner, view) = placing(state.clone(), 1, Duration::ZERO, Some(7));
        let request = from_two(&state, Duration::from_secs(10), false);
        let admitted = tokio::spawn(async move { owner.admit(&request).await });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!admitted.is_finished(), "placed before the renewal");

        let mut renewed = state;
        let renew = Command::Renew {
            node: NodeId(1),
            incarnation: 7,
        };
        renewed.apply(3, renew).unwrap();
        view.0.send_replace(Arc::new(renewed));
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(admitted.is_finished(), "still held after the renewal");
        assert_eq!(
            admitted.await.unwrap(),
            Err(Response::Stale { table_version: 3 })
        );
    }

    /// A granted call runs on an active node; a leaving node refuses it as stale, and a
    /// moving shard as moving.
    #[tokio::test(start_paused = true)]
    async fn a_granted_call_needs_an_active_node_and_a_settled_shard() {
        let state = founded();
        let second = Duration::from_secs(1);
        let (host, _view) = placing(state.clone(), 2, Duration::ZERO, None);
        assert_eq!(host.admit(&from_two(&state, second, true)).await, Ok(()));

        let mut leaving = state.clone();
        leaving
            .apply(3, Command::Drain { node: NodeId(2) })
            .unwrap();
        let (host, _view) = placing(leaving.clone(), 2, Duration::ZERO, None);
        let answer = host.admit(&from_two(&leaving, second, true)).await;
        assert_eq!(answer, Err(Response::Stale { table_version: 3 }));

        let (begun, _done) = handoff(&state);
        let (host, _view) = placing(begun.clone(), 2, Duration::ZERO, None);
        let answer = host.admit(&from_two(&begun, second, true)).await;
        assert_eq!(answer, Err(Response::Moving { to: NodeId(2) }));
    }

    /// The owner admits a request routed by its own table, and another node rejects it
    /// with its table version.
    #[tokio::test(start_paused = true)]
    async fn only_the_owner_admits() {
        let state = founded();
        let route = Router::new(Arc::new(View(watch::Sender::new(Arc::new(state.clone())))))
            .route(&grain())
            .unwrap();

        let (owner, _view) = inbound(state.clone(), 1);
        assert_eq!(owner.admit(&request(route, None)).await, Ok(()));

        let (other, _view) = inbound(state, 2);
        assert_eq!(
            other.admit(&request(route, None)).await,
            Err(Response::Stale { table_version: 2 })
        );
    }

    /// A request routed under an Epoch the receiver has since replaced is rejected, even
    /// when it still names the receiver as owner.
    #[tokio::test(start_paused = true)]
    async fn old_epoch_is_rejected() {
        let state = founded();
        let route = Router::new(Arc::new(View(watch::Sender::new(Arc::new(state.clone())))))
            .route(&grain())
            .unwrap();

        let (owner, _view) = inbound(moved(&state, 1), 1);
        assert_eq!(
            owner.admit(&request(route, None)).await,
            Err(Response::Stale { table_version: 3 })
        );
    }

    /// A receiver behind the sender waits for the sender's table within the call's
    /// remaining time, and rejects the request once that runs out.
    #[tokio::test(start_paused = true)]
    async fn receiver_waits_for_the_senders_table() {
        let state = founded();
        let newer = moved(&state, 2);
        let route = Router::new(Arc::new(View(watch::Sender::new(Arc::new(newer.clone())))))
            .route(&grain())
            .unwrap();

        let (behind, view) = inbound(state.clone(), 2);
        let admitted = tokio::spawn({
            let request = request(route, Some(Duration::from_secs(5)));
            async move { behind.admit(&request).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        view.0.send_replace(Arc::new(newer));
        assert_eq!(admitted.await.unwrap(), Ok(()));

        let (stuck, _view) = inbound(state, 2);
        let late = request(route, Some(Duration::from_secs(5)));
        assert_eq!(
            stuck.admit(&late).await,
            Err(Response::Stale { table_version: 2 })
        );
    }

    /// A one-way message to a receiver behind the sender waits for its table too, within
    /// [`ONE_WAY_WAIT`], and a message that names no owner on the receiver yet is admitted
    /// once the receiver has applied it.
    #[tokio::test(start_paused = true)]
    async fn one_way_message_waits_for_the_senders_table() {
        let state = founded();
        let newer = moved(&state, 2);
        let route = Router::new(Arc::new(View(watch::Sender::new(Arc::new(newer.clone())))))
            .route(&grain())
            .unwrap();

        let (behind, view) = inbound(state.clone(), 2);
        let admitted = tokio::spawn({
            let request = request(route, None);
            async move { behind.admit(&request).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        view.0.send_replace(Arc::new(newer));
        assert_eq!(admitted.await.unwrap(), Ok(()));

        let first = Router::new(Arc::new(View(watch::Sender::new(Arc::new(state.clone())))))
            .route(&grain())
            .unwrap();
        let (unbootstrapped, view) = inbound(ControlState::default(), 1);
        let admitted = tokio::spawn({
            let request = request(first, None);
            async move { unbootstrapped.admit(&request).await }
        });
        tokio::time::sleep(ONE_WAY_WAIT / 2).await;
        view.0.send_replace(Arc::new(state));
        assert_eq!(admitted.await.unwrap(), Ok(()));
    }

    /// `state` with a Handoff of the grain's shard to node 2 begun at index 3, and the same
    /// Handoff completed at index 4.
    fn handoff(state: &ControlState) -> (ControlState, ControlState) {
        let shard = state.shard_of(&grain()).unwrap().first;
        let mut begun = state.clone();
        let command = Command::BeginHandoff {
            shard,
            to: NodeId(2),
        };
        begun.apply(3, command).unwrap();
        let mut done = begun.clone();
        done.apply(4, Command::CompleteHandoff { shard }).unwrap();
        (begun, done)
    }

    /// While its shard moves, the owner answers "moving", naming the target (E5, AC-2).
    #[tokio::test(start_paused = true)]
    async fn owner_answers_moving_during_a_handoff() {
        let (begun, _) = handoff(&founded());
        let route = Router::new(Arc::new(View(watch::Sender::new(Arc::new(begun.clone())))))
            .route(&grain())
            .unwrap();

        let (owner, _view) = inbound(begun, 1);
        let answer = owner.admit(&request(route, None)).await;
        assert_eq!(answer, Err(Response::Moving { to: NodeId(2) }));
    }

    /// A "moving" answer makes the sender wait for its next table and send along it; it
    /// does not use up the one retry of a stale route (E5, AC-3).
    #[tokio::test(start_paused = true)]
    async fn moving_answer_waits_for_the_next_table() {
        let state = founded();
        let (_, done) = handoff(&state);
        let view = Arc::new(View(watch::Sender::new(Arc::new(state))));
        let transport = Arc::new(Scripted {
            sends: Mutex::default(),
            answer: Box::new({
                let view = Arc::clone(&view);
                move |index| match index {
                    0 => {
                        view.0.send_replace(Arc::new(done.clone()));
                        Response::Moving { to: NodeId(2) }
                    }
                    1 => Response::Stale { table_version: 4 },
                    _ => Response::Reply(b"done".to_vec()),
                }
            }),
        });
        let outbound = Outbound::new(Router::new(view), NodeId(9), transport.clone());

        assert_eq!(outbound.call(call(None)).await, Ok(b"done".to_vec()));
        assert_eq!(
            *transport.sends.lock().unwrap(),
            [
                (NodeId(1), 2, Epoch(1)),
                (NodeId(2), 4, Epoch(4)),
                (NodeId(2), 4, Epoch(4))
            ]
        );
    }

    /// A grain whose shard this node is handing off counts as remote, so its calls wait for
    /// the Handoff instead of running here; once it ended, the new owner runs them.
    #[test]
    fn moving_shard_is_remote_on_its_owner() {
        let (begun, done) = handoff(&founded());
        let outbound = |state: ControlState, local: u64| {
            let view = Arc::new(View(watch::Sender::new(Arc::new(state))));
            let transport = Arc::new(Scripted {
                sends: Mutex::default(),
                answer: Box::new(|_| Response::Reply(Vec::new())),
            });
            Outbound::new(Router::new(view), NodeId(local), transport)
        };

        assert!(outbound(begun.clone(), 1).is_remote(&grain()));
        assert_eq!(outbound(begun, 1).epoch(&grain()), Some(Epoch(1)));
        assert!(!outbound(done.clone(), 2).is_remote(&grain()));
        assert_eq!(outbound(done.clone(), 2).epoch(&grain()), Some(Epoch(4)));
        assert_eq!(outbound(done, 1).epoch(&grain()), None);
    }

    /// A send's node, op, generation and arguments.
    type Sent = (u64, Op, u64, Vec<u8>);

    /// A transport that records each send's node, op, generation and arguments. It answers
    /// a Release with the migration context `[7]`, never answers the first Adopt, and
    /// answers every other send.
    #[derive(Default)]
    struct LosingAdopt {
        /// Each send: the node, the op, the generation and the arguments.
        sends: Mutex<Vec<Sent>>,
    }

    impl Transport for LosingAdopt {
        fn send(
            &self,
            to: NodeId,
            request: Request,
        ) -> BoxFuture<'static, Result<Response, CallError>> {
            let mut sends = self.sends.lock().unwrap();
            let adopts = sends.iter().filter(|(_, op, ..)| *op == Op::Adopt).count();
            let (op, args) = (request.op, request.call.args);
            sends.push((to.0, op, request.generation, args));
            match op {
                Op::Release => Box::pin(std::future::ready(Ok(Response::Reply(vec![MIGRATED, 7])))),
                Op::Adopt if adopts == 0 => Box::pin(std::future::pending()),
                _ => Box::pin(std::future::ready(Ok(Response::Reply(vec![MIGRATED])))),
            }
        }
    }

    /// An Adopt that gets no answer is sent again, with the same generation and migration
    /// context, until one is answered; the move then succeeds.
    #[tokio::test(start_paused = true)]
    async fn an_unanswered_adopt_is_sent_again() {
        let mut state = founded();
        state.apply(3, Command::Join { node: NodeId(3) }).unwrap();
        let (owner, _view) = placing(state.clone(), 1, Duration::ZERO, None);
        let losing = Arc::new(LosingAdopt::default());
        let transport: Arc<dyn Transport> = losing.clone();
        let owner = owner.migrating(&transport);
        let timeout = Duration::from_secs(10);
        let placed = owner.admit(&from_two(&state, timeout, false)).await;
        assert_eq!(
            placed,
            Err(Response::Placed {
                node: NodeId(2),
                generation: 1,
            })
        );

        let answer = owner
            .migrate(&from_two(&state, timeout, false), NodeId(3))
            .await;
        assert_eq!(answer, Response::Reply(vec![MIGRATED]));
        let sends = losing.sends.lock().unwrap();
        let adopt = (3, Op::Adopt, 2, vec![7]);
        assert_eq!(
            *sends,
            [(2, Op::Release, 1, Vec::new()), adopt.clone(), adopt]
        );
    }

    /// A repeated Adopt of a placement the node took already keeps no second migration
    /// context: its answer was lost, and the grain may have used the first one since.
    #[tokio::test(start_paused = true)]
    async fn a_repeated_adopt_keeps_the_context_once() {
        let state = founded();
        let (target, _view) = placing(state.clone(), 2, Duration::ZERO, None);
        let kept = Arc::new(Mutex::new(Vec::new()));
        let adopt = Request {
            generation: 5,
            op: Op::Adopt,
            ..from_two(&state, Duration::from_secs(1), false)
        };

        for _ in 0..2 {
            let kept = Arc::clone(&kept);
            let answer = target
                .adopt(&adopt, move |keep| kept.lock().unwrap().push(keep))
                .await;
            assert_eq!(answer, Ok(()));
        }
        assert_eq!(*kept.lock().unwrap(), [true]);
    }
}
