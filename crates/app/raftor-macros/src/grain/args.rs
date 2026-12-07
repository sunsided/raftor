//! The arguments of
//! `#[grain(type_id = …, interface = …, version = …, min_version = …, state = …, parallel,
//! unconfirmed, local, prefer_local, immovable)]`.

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::quote;
use syn::LitInt;
use syn::Type;
use syn::meta::ParseNestedMeta;
use syn::parse::Parser;

/// Parsed grain arguments.
pub(crate) struct Args {
    /// `type_id = n`: the grain type's stable id.
    pub(crate) type_id: u32,
    /// `interface = n`: the interface id; defaults to the type id.
    pub(crate) interface: u32,
    /// `version = n`: the interface version; defaults to 1.
    pub(crate) version: u16,
    /// `min_version = n`: the oldest interface version the type still accepts calls of;
    /// defaults to `version`. Never above it.
    pub(crate) min_version: u16,
    /// `state = Type`: the Grain State type; defaults to `()`.
    pub(crate) state: TokenStream,
    /// `parallel`: run shared turns as parallel tasks.
    pub(crate) parallel: bool,
    /// `unconfirmed`: turn the output gate off for this grain type.
    pub(crate) unconfirmed: bool,
    /// `local`: calls never leave the node, so arguments and results need no encoding.
    pub(crate) local: bool,
    /// The `Placement` variant: `PreferLocal` with `prefer_local`, which activates a grain
    /// on the node of the call that activates it; `Owner` otherwise.
    pub(crate) placement: TokenStream,
    /// `immovable`: the owner refuses to migrate an activation of this type.
    pub(crate) immovable: syn::LitBool,
}

impl Args {
    /// Parse the attribute's arguments; `type_id` is required.
    pub(crate) fn parse(tokens: TokenStream) -> syn::Result<Self> {
        let (mut type_id, mut interface, mut version, mut min_version) = (None, None, None, None);
        let (mut state, mut parallel, mut unconfirmed, mut local) = (None, false, false, false);
        let (mut prefer_local, mut immovable) = (false, false);
        let parser = syn::meta::parser(|meta| {
            if meta.path.is_ident("type_id") {
                type_id = Some(int(&meta)?);
            } else if meta.path.is_ident("interface") {
                interface = Some(int(&meta)?);
            } else if meta.path.is_ident("version") {
                version = Some(int(&meta)?);
            } else if meta.path.is_ident("min_version") {
                min_version = Some(int(&meta)?);
            } else if meta.path.is_ident("state") {
                let ty: Type = meta.value()?.parse()?;
                state = Some(quote!(#ty));
            } else if meta.path.is_ident("parallel") {
                parallel = true;
            } else if meta.path.is_ident("unconfirmed") {
                unconfirmed = true;
            } else if meta.path.is_ident("local") {
                local = true;
            } else if meta.path.is_ident("prefer_local") {
                prefer_local = true;
            } else if meta.path.is_ident("immovable") {
                immovable = true;
            } else {
                return Err(meta.error(
                    "expected type_id, interface, version, min_version, state, parallel, \
                     unconfirmed, local, prefer_local or immovable",
                ));
            }
            Ok(())
        });
        parser.parse2(tokens)?;

        let type_id = type_id
            .ok_or_else(|| syn::Error::new(Span::call_site(), "#[grain] needs `type_id = …`"))?;

        let version = version.unwrap_or(1);
        let min_version = min_version.unwrap_or(version);
        refuse_conflicts(version, min_version, local, prefer_local, immovable)?;

        Ok(Self {
            type_id,
            interface: interface.unwrap_or(type_id),
            version,
            min_version,
            state: state.unwrap_or_else(|| quote!(())),
            parallel,
            unconfirmed,
            local,
            placement: if prefer_local {
                quote!(PreferLocal)
            } else {
                quote!(Owner)
            },
            immovable: syn::LitBool::new(immovable, Span::call_site()),
        })
    }
}

/// Refuse arguments that contradict each other: `min_version` above `version`, a `local`
/// grain that is `prefer_local`, or an `immovable` one that is not.
fn refuse_conflicts(
    version: u16,
    min_version: u16,
    local: bool,
    prefer_local: bool,
    immovable: bool,
) -> syn::Result<()> {
    if min_version > version {
        return Err(syn::Error::new(
            Span::call_site(),
            "`min_version` must not be above `version`",
        ));
    }

    if local && prefer_local {
        return Err(syn::Error::new(
            Span::call_site(),
            "a `local` grain cannot be `prefer_local`: placing it elsewhere needs its calls \
             encoded",
        ));
    }

    if immovable && !prefer_local {
        return Err(syn::Error::new(
            Span::call_site(),
            "only a `prefer_local` grain moves, so only it can be `immovable`",
        ));
    }

    Ok(())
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
