//! Rules the compiler enforces for grain code.

/// Each file under `tests/ui` must fail to compile with the recorded error.
#[test]
fn ui() {
    trybuild::TestCases::new().compile_fail("tests/ui/*.rs");
}
