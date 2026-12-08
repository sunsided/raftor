//! Grains compiled to WebAssembly components (issue #132): the counter in `tests/guest`,
//! loaded into nodes and called with encoded calls.

use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::OnceLock;

use raftor::CallError;
use raftor::GrainId;
use raftor::GrainTypeId;
use raftor::InterfaceId;
use raftor::MemoryStorage;
use raftor::MethodId;
use raftor::Node;
use raftor::Versions;
use raftor::wasm::Component;
use raftor::wasm::decode_reply;

/// The counter's first grain type.
const FIRST: (u32, u32) = (301, 0x3001);

/// The counter's second grain type, with the same code.
const SECOND: (u32, u32) = (302, 0x3002);

/// The counter component, built once for all tests.
fn component() -> Component {
    static BYTES: OnceLock<Vec<u8>> = OnceLock::new();
    let bytes = BYTES.get_or_init(build_guest);

    Component::new(bytes).expect("the guest is a valid component")
}

/// Build `tests/guest` for `wasm32-wasip2` and read the component. The build runs without
/// the flags of the build running the tests, such as coverage instrumentation, which the
/// guest's target cannot take.
fn build_guest() -> Vec<u8> {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/guest/Cargo.toml");
    let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join("guest");
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let status = Command::new(cargo)
        .args([
            "build",
            "--release",
            "--locked",
            "--target",
            "wasm32-wasip2",
        ])
        .arg("--manifest-path")
        .arg(&manifest)
        .arg("--target-dir")
        .arg(&target)
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("RUSTC_WRAPPER")
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env_remove("LLVM_PROFILE_FILE")
        .env_remove("CARGO_BUILD_TARGET")
        .status()
        .expect("cargo runs");
    assert!(
        status.success(),
        "the guest did not build; is the wasm32-wasip2 target installed?"
    );

    let wasm = target.join("wasm32-wasip2/release/raftor_wasm_guest.wasm");
    std::fs::read(wasm).expect("the built component")
}

/// A node with the counter registered as both grain types, over `storage`.
fn node(storage: Arc<MemoryStorage>) -> Node {
    let component = component();
    let versions = Versions { min: 1, max: 1 };
    let kind = |(type_id, interface): (u32, u32)| {
        component.kind(GrainTypeId(type_id), InterfaceId(interface), versions)
    };

    Node::builder()
        .storage(storage)
        .kind(kind(FIRST))
        .kind(kind(SECOND))
        .build()
}

/// Call `method` of counter `key` of grain type `kind` with `args`, and decode the reply.
async fn call(
    node: &Node,
    (type_id, interface): (u32, u32),
    key: &str,
    method: u16,
    args: Vec<u8>,
) -> Result<Vec<u8>, CallError<String>> {
    let grain = GrainId::new(GrainTypeId(type_id), key);
    let call = node.call(grain, InterfaceId(interface), 1, MethodId(method), args);
    let reply = call.await.map_err(CallError::widen)?;

    decode_reply(&reply)
}

/// Add `amount` to counter `key` of grain type `kind`, and return the new total.
async fn add(
    node: &Node,
    kind: (u32, u32),
    key: &str,
    amount: u64,
) -> Result<u64, CallError<String>> {
    let reply = call(node, kind, key, 1, amount.to_le_bytes().to_vec()).await?;
    let bytes = reply.try_into().expect("an eight-byte total");

    Ok(u64::from_le_bytes(bytes))
}

/// Two grain types run the same component, each with its own state, and a second node over
/// the same storage reads what the first one committed.
#[tokio::test]
async fn a_component_keeps_its_state_through_the_storage() {
    let storage = Arc::new(MemoryStorage::new());
    let first = node(Arc::clone(&storage));

    assert_eq!(add(&first, FIRST, "a", 3).await, Ok(3));
    assert_eq!(add(&first, FIRST, "a", 4).await, Ok(7));
    assert_eq!(add(&first, SECOND, "a", 10).await, Ok(10));
    assert_eq!(add(&first, SECOND, "a", 1).await, Ok(11));

    let second = node(storage);
    assert_eq!(add(&second, FIRST, "a", 1).await, Ok(8));
    assert_eq!(add(&second, SECOND, "a", 1).await, Ok(12));
}

/// An error, a trap, running out of fuel or growing past the memory limit leaves the state
/// as it was, and the next call runs on a new instance.
#[tokio::test]
async fn a_failed_call_keeps_the_state() {
    let node = node(Arc::new(MemoryStorage::new()));
    assert_eq!(add(&node, FIRST, "b", 5).await, Ok(5));

    let refused = call(&node, FIRST, "b", 2, Vec::new()).await;
    assert_eq!(refused, Err(CallError::Application("refused".into())));
    let trapped = call(&node, FIRST, "b", 3, Vec::new()).await;
    assert_eq!(trapped, Err(CallError::Poisoned));
    let spun = call(&node, FIRST, "b", 4, Vec::new()).await;
    assert_eq!(spun, Err(CallError::Poisoned), "fuel runs out");
    let hoarded = call(&node, FIRST, "b", 5, Vec::new()).await;
    assert_eq!(hoarded, Err(CallError::Poisoned), "memory runs out");

    assert_eq!(add(&node, FIRST, "b", 1).await, Ok(6));
}

/// A component's digest is the SHA-256 multihash of its bytes, the same at every load, and
/// the grain types made from it carry it (issue #197).
#[test]
fn a_component_has_a_digest() {
    let (first, second) = (component(), component());
    let digest = first.digest();
    assert_eq!(digest, second.digest());
    let text = digest.to_string();
    assert!(text.starts_with("1220") && text.len() == 68, "{text}");
    let versions = Versions { min: 1, max: 1 };
    let kind = first.kind(GrainTypeId(FIRST.0), InterfaceId(FIRST.1), versions);
    assert_eq!(kind.code_digest(), Some(digest));
}

/// A component that is not one fails to load.
#[test]
fn invalid_bytes_fail_to_load() {
    let error = Component::new(b"not wasm").err().expect("not a component");
    assert!(
        error.to_string().starts_with("cannot load the component: "),
        "{error}"
    );
}

/// The default grain has no component, so a grain type that makes it answers every call
/// with `Unavailable`.
#[tokio::test]
async fn a_grain_without_a_component_is_unavailable() {
    let versions = Versions { min: 1, max: 1 };
    let kind = raftor::GrainKind::new(
        GrainTypeId(FIRST.0),
        InterfaceId(FIRST.1),
        versions,
        raftor::wasm::WasmGrain::default,
    );
    let node = Node::builder().kind(kind).build();

    let answer = call(&node, FIRST, "c", 1, Vec::new()).await;
    assert_eq!(answer, Err(CallError::Unavailable));
}
