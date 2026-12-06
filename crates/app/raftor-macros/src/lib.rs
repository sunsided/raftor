//! Procedural macros for Raftor. Use them through the `raftor` crate, never directly:
//! generated code refers only to `::raftor::__private` (ADR 0008).

#![forbid(unsafe_code)]

mod grain;
mod message;

use proc_macro::TokenStream;

/// Derive `raftor::Message` for a struct whose fields each carry `#[id(n)]`.
///
/// Ids are stable field numbers, at least 1 and unique within the struct. They decide the
/// encoding; field names and order do not.
#[proc_macro_derive(Message, attributes(id))]
pub fn derive_message(input: TokenStream) -> TokenStream {
    message::expand(&syn::parse_macro_input!(input)).into()
}

/// Turn a grain's inherent `impl` block into a grain type with a proxy.
///
/// See the `raftor` crate for the full syntax.
#[proc_macro_attribute]
pub fn grain(args: TokenStream, input: TokenStream) -> TokenStream {
    let item = syn::parse_macro_input!(input as syn::ItemImpl);

    grain::expand(args.into(), item)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
