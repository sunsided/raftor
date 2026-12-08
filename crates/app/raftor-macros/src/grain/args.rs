//! The arguments of
//! `#[grain(type_id = …, interface = …, version = …, min_version = …, state = …, parallel,
//! unconfirmed, local, prefer_local, least_loaded, immovable)]`, or of
//! `#[grain(implements = path::Trait, type_id = …, min_version = …, state = …, …)]`.

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::quote;
use syn::LitInt;
use syn::Type;
use syn::meta::ParseNestedMeta;
use syn::parse::Parser;
use syn::spanned::Spanned;

use crate::proxy::Ids;

/// Where a grain's interface comes from.
pub(crate) enum Declares {
    /// The impl block declares it: `type_id`, `interface`, `version`, `local`.
    Own(Ids),
    /// `implements = path::Trait`: an `#[interface]` trait elsewhere declares it.
    Implements(syn::Path),
}

/// Parsed grain arguments.
pub(crate) struct Args {
    /// The grain's interface.
    pub(crate) declares: Declares,
    /// `type_id = n`: the grain type's stable id; for an implementation, checked against
    /// the interface's `grain`.
    pub(crate) type_id: Option<u32>,
    /// `min_version = n`: the oldest interface version the type still accepts calls of;
    /// defaults to the interface's version. Never above it.
    pub(crate) min_version: Option<u16>,
    /// `state = Type`: the Grain State type; defaults to `()`.
    pub(crate) state: TokenStream,
    /// `parallel`: run shared turns as parallel tasks.
    pub(crate) parallel: bool,
    /// `unconfirmed`: turn the output gate off for this grain type.
    pub(crate) unconfirmed: bool,
    /// `prefer_local` or `least_loaded`: grains may activate off their owner.
    pub(crate) placed: bool,
    /// The `Placement` variant: `PreferLocal` with `prefer_local`, which activates a grain
    /// on the node of the call that activates it; `LeastLoaded` with `least_loaded`, which
    /// activates it on the node its owner placed the fewest grains on; `Owner` otherwise.
    pub(crate) placement: TokenStream,
    /// `immovable`: the owner refuses to migrate an activation of this type.
    pub(crate) immovable: syn::LitBool,
}

impl Args {
    /// Parse the attribute's arguments; `type_id` or `implements` is required.
    pub(crate) fn parse(tokens: TokenStream) -> syn::Result<Self> {
        let raw = Raw::parse(tokens)?;
        let (prefer_local, least_loaded) = (raw.has("prefer_local"), raw.has("least_loaded"));
        let placement = placement(prefer_local, least_loaded)?;
        let placed = prefer_local || least_loaded;
        let declares = raw.declares(placed)?;

        Ok(Self {
            declares,
            type_id: raw.type_id,
            min_version: raw.min_version,
            state: raw.state.clone().unwrap_or_else(|| quote!(())),
            parallel: raw.has("parallel"),
            unconfirmed: raw.has("unconfirmed"),
            placed,
            placement,
            immovable: syn::LitBool::new(raw.has("immovable"), Span::call_site()),
        })
    }
}

/// The arguments as written, before defaults and checks.
#[derive(Default)]
struct Raw {
    /// `implements = path::Trait`.
    implements: Option<syn::Path>,
    /// `type_id = n`.
    type_id: Option<u32>,
    /// `interface = n`.
    interface: Option<u32>,
    /// `version = n`.
    version: Option<u16>,
    /// `min_version = n`.
    min_version: Option<u16>,
    /// `state = Type`.
    state: Option<TokenStream>,
    /// The [`FLAGS`] given.
    flags: Vec<String>,
    /// Where `interface`, `version` and `local` were given, which only a grain that
    /// declares its own interface takes.
    interface_args: Vec<(String, Span)>,
}

/// The arguments without a value.
const FLAGS: [&str; 6] = [
    "parallel",
    "unconfirmed",
    "local",
    "prefer_local",
    "least_loaded",
    "immovable",
];

impl Raw {
    /// Read the arguments from `tokens`.
    fn parse(tokens: TokenStream) -> syn::Result<Self> {
        let mut raw = Self::default();
        syn::meta::parser(|meta| raw.set(&meta)).parse2(tokens)?;

        Ok(raw)
    }

    /// Take the argument `meta`.
    fn set(&mut self, meta: &ParseNestedMeta<'_>) -> syn::Result<()> {
        let path = &meta.path;
        if let Some(name) = ["interface", "version", "local"]
            .into_iter()
            .find(|name| path.is_ident(name))
        {
            self.interface_args.push((name.to_owned(), path.span()));
        }
        if path.is_ident("implements") {
            self.implements = Some(meta.value()?.parse()?);
        } else if path.is_ident("type_id") {
            self.type_id = Some(int(meta)?);
        } else if path.is_ident("interface") {
            self.interface = Some(int(meta)?);
        } else if path.is_ident("version") {
            self.version = Some(int(meta)?);
        } else if path.is_ident("min_version") {
            self.min_version = Some(int(meta)?);
        } else if path.is_ident("state") {
            let ty: Type = meta.value()?.parse()?;
            self.state = Some(quote!(#ty));
        } else {
            let name = path
                .get_ident()
                .map_or_else(String::new, ToString::to_string);
            if !FLAGS.contains(&name.as_str()) {
                return Err(meta.error(
                    "expected implements, type_id, interface, version, min_version, state, \
                     parallel, unconfirmed, local, prefer_local, least_loaded or immovable",
                ));
            }
            self.flags.push(name);
        }

        Ok(())
    }

    /// Whether the flag `name` was given.
    fn has(&self, name: &str) -> bool {
        self.flags.iter().any(|flag| flag == name)
    }

    /// Where the grain's interface comes from, given whether it is `placed` off its owner.
    fn declares(&self, placed: bool) -> syn::Result<Declares> {
        let Some(path) = &self.implements else {
            let ids = own_ids(
                self.type_id,
                self.interface,
                self.version,
                self.has("local"),
            )?;
            let versions = (ids.version, self.min_version.unwrap_or(ids.version));
            refuse_conflicts(
                Some(versions),
                self.has("local"),
                placed,
                self.has("immovable"),
            )?;
            return Ok(Declares::Own(ids));
        };

        if let Some((name, span)) = self.interface_args.first() {
            return Err(syn::Error::new(
                *span,
                format!("an implementation takes `{name}` from its interface"),
            ));
        }
        refuse_conflicts(None, false, placed, self.has("immovable"))?;

        Ok(Declares::Implements(path.clone()))
    }
}

/// The ids of a grain that declares its own interface: `type_id` is required, `interface`
/// defaults to it and `version` to 1.
fn own_ids(
    type_id: Option<u32>,
    interface: Option<u32>,
    version: Option<u16>,
    local: bool,
) -> syn::Result<Ids> {
    let grain_type = type_id
        .ok_or_else(|| syn::Error::new(Span::call_site(), "#[grain] needs `type_id = …`"))?;

    Ok(Ids {
        grain_type,
        interface: interface.unwrap_or(grain_type),
        version: version.unwrap_or(1),
        local,
    })
}

/// The `Placement` variant that `prefer_local` and `least_loaded` choose; at most one may
/// be set.
fn placement(prefer_local: bool, least_loaded: bool) -> syn::Result<TokenStream> {
    match (prefer_local, least_loaded) {
        (true, true) => Err(syn::Error::new(
            Span::call_site(),
            "a grain is either `prefer_local` or `least_loaded`, not both",
        )),
        (true, false) => Ok(quote!(PreferLocal)),
        (false, true) => Ok(quote!(LeastLoaded)),
        (false, false) => Ok(quote!(Owner)),
    }
}

/// Refuse arguments that contradict each other: `min_version` above `version` (given as
/// `(version, min_version)` when known here), a `local` grain that is `placed` off its
/// owner (`prefer_local` or `least_loaded`), or an `immovable` one that is not.
fn refuse_conflicts(
    versions: Option<(u16, u16)>,
    local: bool,
    placed: bool,
    immovable: bool,
) -> syn::Result<()> {
    if versions.is_some_and(|(version, min_version)| min_version > version) {
        return Err(syn::Error::new(
            Span::call_site(),
            "`min_version` must not be above `version`",
        ));
    }

    if local && placed {
        return Err(syn::Error::new(
            Span::call_site(),
            "a `local` grain cannot be `prefer_local` or `least_loaded`: placing it \
             elsewhere needs its calls encoded",
        ));
    }

    if immovable && !placed {
        return Err(syn::Error::new(
            Span::call_site(),
            "only a `prefer_local` or `least_loaded` grain moves, so only it can be \
             `immovable`",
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
