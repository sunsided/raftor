//! Enum variants need named, numbered fields: a tuple variant is rejected.

#[derive(raftor::Message)]
enum Reason {
    #[id(1)]
    Code(u32),
}

fn main() {}
