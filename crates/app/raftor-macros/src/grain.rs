//! `#[grain(...)]` on a grain's inherent `impl` block.
//!
//! Generates, next to the unchanged `impl` block:
//!
//! - unless the block `implements` an `#[interface]` trait, the interface it declares
//!   itself: `<Name>Request` and `<Name>Ref` ([`crate::proxy`]);
//! - the `Grain` implementation that dispatches requests, timers, reminders and the
//!   activation hook. For an implementation, matching the interface's requests checks that
//!   each method exists, with the interface's argument and reply types.

mod args;

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;
use syn::ImplItem;
use syn::ItemImpl;
use syn::spanned::Spanned;

use crate::grain::args::Args;
use crate::grain::args::Declares;
use crate::method::Delivery;
use crate::method::Hook;
use crate::method::Method;
use crate::method::Source;
use crate::proxy::Proxy;

/// The request enum and proxy that are the grain's requests and references.
struct Paths {
    /// `<Name>Request`.
    request: syn::Path,
    /// `<Name>Ref`.
    proxy: syn::Path,
}

/// Expand `#[grain(args)]` on `item`.
pub(crate) fn expand(args: TokenStream, mut item: ItemImpl) -> syn::Result<TokenStream> {
    let args = Args::parse(args)?;
    check_impl(&item)?;
    let name = grain_name(&item)?;

    let generated = match &args.declares {
        Declares::Own(ids) => {
            let (mut methods, hooks) = collect(&mut item, Source::Grain)?;
            link_docs(&name, &mut methods);
            let (request, proxy) = (format_ident!("{name}Request"), format_ident!("{name}Ref"));
            let doc = format!("A Grain Reference to a [`{name}`] grain.");
            let interface = Proxy {
                vis: &syn::parse_quote!(pub),
                request: request.clone(),
                reference: proxy.clone(),
                docs: quote!(#[doc = #doc]),
                ids: ids.clone(),
                methods: &methods,
            }
            .expand();
            let paths = Paths {
                request: request.into(),
                proxy: proxy.into(),
            };
            let grain_impl = grain_impl(&name, &paths, &args, &methods, &hooks);
            quote!(#interface #grain_impl)
        }
        Declares::Implements(path) => {
            let (methods, hooks) = collect(&mut item, Source::Implementation)?;
            let paths = Paths {
                request: suffixed(path, "Request"),
                proxy: suffixed(path, "Ref"),
            };
            grain_impl(&name, &paths, &args, &methods, &hooks)
        }
    };

    Ok(quote! {
        #item
        #generated
    })
}

/// `path` with `suffix` appended to its last segment: `api::Account` becomes
/// `api::AccountRef`.
fn suffixed(path: &syn::Path, suffix: &str) -> syn::Path {
    let mut path = path.clone();
    if let Some(last) = path.segments.last_mut() {
        last.ident = format_ident!("{}{suffix}", last.ident);
    }

    path
}

/// Reject `impl` blocks the macro cannot turn into a grain.
fn check_impl(item: &ItemImpl) -> syn::Result<()> {
    if let Some((path, _)) = &item.trait_ {
        return Err(syn::Error::new(
            path.span(),
            "#[grain] goes on an inherent impl block",
        ));
    }
    if !item.generics.params.is_empty() {
        return Err(syn::Error::new(
            item.generics.span(),
            "grain types cannot be generic",
        ));
    }

    Ok(())
}

/// The grain type's name, from `impl Name`.
fn grain_name(item: &ItemImpl) -> syn::Result<syn::Ident> {
    match &*item.self_ty {
        syn::Type::Path(path) if path.qself.is_none() => path
            .path
            .get_ident()
            .cloned()
            .ok_or_else(|| syn::Error::new(path.span(), "expected `impl GrainName`")),
        other => Err(syn::Error::new(other.span(), "expected `impl GrainName`")),
    }
}

/// The hook functions of a grain, each at most once.
#[derive(Default)]
struct Hooks {
    /// `#[timer]`.
    timer: Option<Hook>,
    /// `#[activate]`.
    activate: Option<Hook>,
    /// `#[reminder]`.
    reminder: Option<Hook>,
    /// `#[dehydrate]`.
    dehydrate: Option<Hook>,
    /// `#[rehydrate]`.
    rehydrate: Option<Hook>,
}

/// Take the `#[method]` and hook functions out of `item`'s attributes.
fn collect(item: &mut ItemImpl, source: Source) -> syn::Result<(Vec<Method>, Hooks)> {
    let (mut methods, mut hooks) = (Vec::new(), Hooks::default());
    for impl_item in &mut item.items {
        let ImplItem::Fn(function) = impl_item else {
            continue;
        };
        if let Some(method) = Method::take(function, source)? {
            if source == Source::Grain && methods.iter().any(|m: &Method| m.id == method.id) {
                return Err(syn::Error::new(function.sig.span(), "method id used twice"));
            }
            methods.push(method);
        } else if let Some(hook) = Hook::take(function, "timer")? {
            set_once(&mut hooks.timer, hook, function.sig.span(), "timer")?;
        } else if let Some(hook) = Hook::take(function, "reminder")? {
            set_once(&mut hooks.reminder, hook, function.sig.span(), "reminder")?;
        } else if let Some(hook) = Hook::take(function, "activate")? {
            set_once(&mut hooks.activate, hook, function.sig.span(), "activate")?;
        } else if let Some(hook) = Hook::take(function, "dehydrate")? {
            set_once(&mut hooks.dehydrate, hook, function.sig.span(), "dehydrate")?;
        } else if let Some(hook) = Hook::take(function, "rehydrate")? {
            set_once(&mut hooks.rehydrate, hook, function.sig.span(), "rehydrate")?;
        }
    }

    Ok((methods, hooks))
}

/// Store `hook` in `slot`, or fail if a hook of that kind was already found.
fn set_once(slot: &mut Option<Hook>, hook: Hook, span: Span, kind: &str) -> syn::Result<()> {
    if slot.replace(hook).is_some() {
        return Err(syn::Error::new(
            span,
            format!("only one #[{kind}] per grain"),
        ));
    }

    Ok(())
}

/// The doc attributes of the proxy methods an impl block that declares its own interface
/// gets: links to the grain's methods.
fn link_docs(name: &syn::Ident, methods: &mut [Method]) {
    for method in methods {
        let fn_name = &method.name;
        let doc = if method.delivery == Delivery::OneWay {
            format!(
                "Send [`{name}::{fn_name}`] to the grain without waiting for it to run. Sent \
                 from an exclusive turn, it leaves at that turn's commit point."
            )
        } else {
            format!("Call [`{name}::{fn_name}`] on the grain.")
        };
        method.docs = vec![syn::parse_quote!(#[doc = #doc])];
    }
}

/// `impl Grain for <Name>`, and the checks of an implementation against its interface.
fn grain_impl(
    name: &syn::Ident,
    paths: &Paths,
    args: &Args,
    methods: &[Method],
    hooks: &Hooks,
) -> TokenStream {
    let private = quote!(::raftor::__private);
    let Args {
        min_version,
        state,
        parallel,
        unconfirmed,
        placement,
        immovable,
        ..
    } = args;
    let Paths { request, proxy } = paths;
    let variants: Vec<_> = methods.iter().map(|m| &m.variant).collect();
    let kinds = methods.iter().map(Method::kind_tokens);
    let dispatch = dispatch_fns(request, methods);
    let hooks = hook_fns(hooks);
    let reference = quote!(<#proxy as #private::Reference>);
    let min_version = min_version.map_or_else(|| quote!(Self::VERSION), |min| quote!(#min));
    let checks = checks(&reference, args);

    quote! {
        impl #private::Grain for #name {
            const TYPE_ID: #private::GrainTypeId = #reference::GRAIN_TYPE;
            const INTERFACE_ID: #private::InterfaceId = #reference::INTERFACE_ID;
            const VERSION: u16 = #reference::VERSION;
            const MIN_VERSION: u16 = #min_version;
            const PARALLEL: bool = #parallel;
            const UNCONFIRMED: bool = #unconfirmed;
            const PLACEMENT: #private::Placement = #private::Placement::#placement;
            const IMMOVABLE: bool = #immovable;
            const LOCAL: bool = #reference::LOCAL;

            type State = #state;
            type Request = #request;
            type Ref = #proxy;

            fn kind(request: &Self::Request) -> #private::TurnKind {
                match *request {
                    #( #request::#variants(..) => #kinds, )*
                }
            }

            #dispatch

            #hooks
        }

        #checks
    }
}

/// Compile-time checks of what an implementation states against its interface: its
/// `type_id`, `min_version`, and the placement of a grain behind a `local` interface. A
/// grain that declares its own interface was checked while parsing.
fn checks(reference: &TokenStream, args: &Args) -> TokenStream {
    let Declares::Implements(_) = args.declares else {
        return TokenStream::new();
    };
    let type_id = args.type_id.map(|type_id| {
        quote! {
            ::core::assert!(
                #reference::GRAIN_TYPE.0 == #type_id,
                "`type_id` differs from the interface's `grain`"
            );
        }
    });
    let min_version = args.min_version.map(|min| {
        quote! {
            ::core::assert!(
                #min <= #reference::VERSION,
                "`min_version` must not be above the interface's `version`"
            );
        }
    });
    let placed = args.placed;

    quote! {
        const _: () = {
            #type_id
            #min_version
            ::core::assert!(
                !(#reference::LOCAL && #placed),
                "a grain behind a `local` interface cannot be `prefer_local` or \
                 `least_loaded`: placing it elsewhere needs its calls encoded"
            );
        };
    }
}

/// The `Grain` functions that call the grain's hooks, for the hooks it has.
fn hook_fns(hooks: &Hooks) -> TokenStream {
    let timer = hooks.timer.as_ref().map(Hook::timer_fn);
    let reminder = hooks.reminder.as_ref().map(Hook::reminder_fn);
    let activate = hooks.activate.as_ref().map(Hook::activate_fn);
    let dehydrate = hooks.dehydrate.as_ref().map(Hook::dehydrate_fn);
    let rehydrate = hooks.rehydrate.as_ref().map(Hook::rehydrate_fn);

    quote! {
        #timer
        #reminder
        #activate
        #dehydrate
        #rehydrate
    }
}

/// `Grain::exclusive` and `Grain::shared`: run the method a request names.
fn dispatch_fns(request: &syn::Path, methods: &[Method]) -> TokenStream {
    let private = quote!(::raftor::__private);
    let exclusive_arms = methods
        .iter()
        .filter(|m| m.exclusive)
        .map(|m| m.dispatch_arm(request));
    let shared_arms = methods
        .iter()
        .filter(|m| !m.exclusive)
        .map(|m| m.dispatch_arm(request));

    quote! {
        fn exclusive<'a, 'b: 'a>(
            &'a mut self,
            ctx: &'a mut #private::ExclusiveContext<'b, Self>,
            request: Self::Request,
        ) -> #private::BoxFuture<'a, #private::Reply> {
            #[allow(unreachable_patterns, reason = "the catch-all is dead when every method has this kind")]
            match request {
                #( #exclusive_arms )*
                _ => unreachable!("shared request dispatched as an exclusive turn"),
            }
        }

        fn shared<'a>(
            &'a self,
            ctx: #private::SharedContext<'a, Self>,
            request: Self::Request,
        ) -> #private::BoxFuture<'a, #private::Reply> {
            #[allow(unreachable_patterns, reason = "the catch-all is dead when every method has this kind")]
            match request {
                #( #shared_arms )*
                _ => unreachable!("exclusive request dispatched as a shared turn"),
            }
        }
    }
}
