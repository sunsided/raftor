//! Procedural macros for Raftor. Use them through the `raftor` crate, never directly:
//! generated code refers only to `::raftor::__private` (ADR 0008).

#![forbid(unsafe_code)]

mod grain;
mod interface;
mod message;
mod method;
mod proxy;

use proc_macro::TokenStream;

/// Derive `raftor::Message` for a struct whose fields each carry `#[id(n)]`, or the codec's
/// `Value` for an enum whose variants each carry `#[id(n)]`, as do the fields of its struct
/// variants.
///
/// Ids are stable numbers, at least 1 and unique within the struct, the enum or one variant.
/// They decide the encoding; names and order do not. Enum variants are unit or have named
/// fields, and every field type of a struct variant implements `Default`, which a missing
/// field decodes as. A reader fails on a variant id it does not know.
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

/// Turn a trait into a grain interface: the request enum and proxy that callers use,
/// without the grain's implementation, which `#[grain(implements = …)]` provides.
///
/// See the `raftor` crate for the full syntax.
#[proc_macro_attribute]
pub fn interface(args: TokenStream, input: TokenStream) -> TokenStream {
    let item = syn::parse_macro_input!(input as syn::ItemTrait);

    interface::expand(args.into(), item)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
