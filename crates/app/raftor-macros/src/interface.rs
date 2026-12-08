//! `#[interface(id = …, version = …, grain = …, local)]` on a trait: what callers of a grain
//! type need, without its implementation.
//!
//! Generates `<Trait>Request` and `<Trait>Ref` ([`crate::proxy`]) in the trait's place. The
//! trait itself is consumed: a grain implements it with
//! `#[grain(implements = path::Trait)]`, not with `impl Trait for …`.

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;
use syn::ItemTrait;
use syn::LitInt;
use syn::TraitItem;
use syn::meta::ParseNestedMeta;
use syn::parse::Parser;
use syn::spanned::Spanned;

use crate::method::Method;
use crate::proxy::Ids;
use crate::proxy::Proxy;

/// Expand `#[interface(args)]` on `item`.
pub(crate) fn expand(args: TokenStream, mut item: ItemTrait) -> syn::Result<TokenStream> {
    let ids = parse_args(args)?;
    if !item.generics.params.is_empty() {
        return Err(syn::Error::new(
            item.generics.span(),
            "interfaces cannot be generic",
        ));
    }

    let mut methods: Vec<Method> = Vec::new();
    for trait_item in &mut item.items {
        let TraitItem::Fn(function) = trait_item else {
            return Err(syn::Error::new(
                trait_item.span(),
                "an interface holds only `#[method]` functions",
            ));
        };
        let method = Method::take_trait(function)?.ok_or_else(|| {
            syn::Error::new(
                function.sig.span(),
                "interface functions need `#[method(id = n)]`",
            )
        })?;
        if methods.iter().any(|m| m.id == method.id) {
            return Err(syn::Error::new(function.sig.span(), "method id used twice"));
        }
        methods.push(method);
    }

    let name = &item.ident;
    let docs = item.attrs.iter().filter(|a| a.path().is_ident("doc"));

    Ok(Proxy {
        vis: &item.vis,
        request: format_ident!("{name}Request"),
        reference: format_ident!("{name}Ref"),
        docs: quote!(#( #docs )*),
        ids,
        methods: &methods,
    }
    .expand())
}

/// Parse `id = n, version = n, grain = n, local`; `id` and `grain` are required.
fn parse_args(tokens: TokenStream) -> syn::Result<Ids> {
    let (mut interface, mut version, mut grain_type, mut local) = (None, None, None, false);
    let parser = syn::meta::parser(|meta| {
        if meta.path.is_ident("id") {
            interface = Some(int(&meta)?);
        } else if meta.path.is_ident("version") {
            version = Some(int(&meta)?);
        } else if meta.path.is_ident("grain") {
            grain_type = Some(int(&meta)?);
        } else if meta.path.is_ident("local") {
            local = true;
        } else {
            return Err(meta.error("expected id, version, grain or local"));
        }
        Ok(())
    });
    parser.parse2(tokens)?;

    let missing = |what| syn::Error::new(Span::call_site(), format!("#[interface] needs `{what}`"));

    Ok(Ids {
        grain_type: grain_type.ok_or_else(|| missing("grain = …"))?,
        interface: interface.ok_or_else(|| missing("id = …"))?,
        version: version.unwrap_or(1),
        local,
    })
}

/// Parse `= <integer>` into any integer type.
fn int<N>(meta: &ParseNestedMeta<'_>) -> syn::Result<N>
where
    N: std::str::FromStr,
    N::Err: std::fmt::Display,
{
    let lit: LitInt = meta.value()?.parse()?;

    lit.base10_parse()
}
