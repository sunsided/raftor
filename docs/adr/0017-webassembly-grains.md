---
status: accepted
---

# Grains compiled to WebAssembly components

A node can run grains whose code is a WebAssembly component that it loads at start (issue
#132). The node runs them in-process with wasmtime, behind the `wasm` feature of the
`raftor` crate. Each one is a grain type like any other: it has an id, an interface and
versions, its state goes through `GrainStorage`, and placement, Epoch fencing and
migration apply to it unchanged.

## The guest interface

A component exports one function:

```wit
export call: func(state: list<u8>, method: u16, args: list<u8>)
    -> result<tuple<list<u8>, list<u8>>, string>;
```

- The state, the arguments and the reply are bytes in a format the component chooses. The
  node stores the state as one bytes field of a message, so the record can gain fields.
- Every call is one exclusive turn. A component has no shared turns, no timers, no
  reminders and no calls to other grains. Each of these would need a host interface that
  the component imports, which can come later as WIT imports.
- `Ok((state, reply))` commits `state` at the end of the turn and answers `reply`.
  `Err(message)` answers `CallError::Application(message)` and leaves the state as it was.
- A trap or running out of fuel answers `CallError::Poisoned`. Growing memory past the
  limit is refused; a guest that aborts on a failed allocation, as Rust's does, traps.
  The instance is dropped, the state stays as it was, and the next call makes a new
  instance. A trap does not count toward quarantine, which counts failed activations.

## Isolation

Each activation has its own instance and store. The instance gets WASI with no granted
capabilities: no files, no environment, no arguments, no sockets. It can still read the
clocks and random numbers that every WASI context provides. A call may use 100 million
units of fuel, and an instance may grow to 64 MiB of linear memory. Both limits are fixed
for now; they become part of the grain type when a component needs others.

The runtime is asynchronous: a call yields to tokio every 100,000 units of fuel, so a long
call does not hold a worker thread.

## Registration

`raftor::wasm::Component::new` compiles a component once. `Component::kind` makes a
`GrainKind` of it, with the type id, interface and versions given at run time, which
`NodeBuilder::kind` registers. One component can back several grain types. The type ids
and interface ids share the rules of ADR 0008 with compiled-in grain types.

Every node of a cluster must register the same component under the same ids. Nodes state
their grain types and interfaces when they join (ADR 0009), but not which code backs them:
two nodes with different components under one id would each run their own code on the
same state.

Callers reach a WebAssembly grain with `Node::call`, which sends an encoded call the way a
typed reference would, and decode the reply with `raftor::wasm::decode_reply`. Nothing
generates typed references for a component.

## Limits

- `NodeBuilder::replicate::<G>()` names a grain type by its Rust type, so a WebAssembly
  grain type cannot keep its records in replica groups (ADR 0015) yet.
- A `Client` reaches grains only through typed references, so only nodes call a
  WebAssembly grain.
- A component can read WASI's clocks and random numbers, which the simulation does not
  control (ADR 0012). A component that uses them is not deterministic under test.

## Alternatives

- **Core modules with a hand-written ABI**: a module that exports `alloc` and `call` over
  raw pointers. Rejected: the component model already defines how lists and results
  cross the boundary, and `wasm32-wasip2` builds components directly.
- **Instance per call**: simpler and stronger isolation, but a component's own caches
  would not survive between turns, and instantiation costs on every call.
- **A shared instance per grain type**: cheaper, but one activation's trap would take down
  every other activation of the type.

## Amendments

- 2026-12-08: Nodes state which code backs a grain type (issue #197). `Component::new`
  takes the SHA-256 digest of the component's bytes. A `GrainKind` made from the
  component carries the digest, and compiled-in grain types carry none. At every start a
  node commits, through the leader, `Command::Code` for each grain type it registers, and
  it skips a type whose digest the control state already lists. So a cluster of
  compiled-in grains appends nothing, and a node restarted with another component
  replaces its digest. The admin endpoint lists the digests at `/api/codes`, as
  multihashes in hex (`1220…`). After it states a digest, a node logs a warning for each
  live member that runs the grain type with other code. A difference is not refused:
  a rolling upgrade of a component runs two side by side, as compiled-in builds may
  (ADR 0008). The cluster does not distribute components or agree on one.
- 2026-12-08: `Client::call` sends an encoded call through a gateway, as `Node::call` does on a
  member, without registering the grain type. Clients can now call a WebAssembly grain too;
  the limit above no longer holds (issue #211).
- 2026-12-09: Besides 64 MiB per linear memory, an instance may create at most 32 core
  instances, 8 memories and 32 tables, and a table may hold at most 65,536 elements.
  wasmtime's defaults are 10,000 of each and no element limit, which let a component
  reserve much before its first call.
