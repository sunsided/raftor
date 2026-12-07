//! A counter grain compiled to a WebAssembly component, for raftor's tests.
//!
//! The state and every number are eight bytes, little-endian. Methods:
//!
//! 1. `add(amount)`: add `amount` and reply with the new total.
//! 2. `refuse`: answer an error, leaving the state as it was.
//! 3. `trap`: panic, which traps the instance.
//! 4. `spin`: loop until the instance runs out of fuel.
//! 5. `hoard`: allocate 128 MiB, more than the instance may have.

wit_bindgen::generate!({ world: "grain", path: "wit" });

/// The component.
struct Counter;

impl Guest for Counter {
    fn call(state: Vec<u8>, method: u16, args: Vec<u8>) -> Result<(Vec<u8>, Vec<u8>), String> {
        match method {
            1 => {
                let total = number(&state).wrapping_add(number(&args));
                let bytes = total.to_le_bytes().to_vec();
                Ok((bytes.clone(), bytes))
            }
            2 => Err("refused".into()),
            3 => panic!("trap requested"),
            4 => {
                let mut count = number(&state);
                loop {
                    count = std::hint::black_box(count.wrapping_add(1));
                }
            }
            5 => {
                // Reserved, not filled, so that only the memory runs out, not the fuel.
                let mut hoard = Vec::with_capacity(128 << 20);
                hoard.push(1_u8);
                Ok((state, std::hint::black_box(hoard)))
            }
            _ => Err(format!("no method {method}")),
        }
    }
}

/// The number in `bytes`, or zero when they hold none.
fn number(bytes: &[u8]) -> u64 {
    bytes.try_into().map(u64::from_le_bytes).unwrap_or(0)
}

export!(Counter);
