//! Variant ids are unique within an enum.

#[derive(raftor::Message)]
enum Reason {
    #[id(1)]
    Closed,
    #[id(1)]
    Frozen,
}

fn main() {}
