//! `#[grain(...)]` on a grain's inherent `impl` block.
//!
//! Generates, next to the unchanged `impl` block:
//!
//! - `<Name>Request`, one variant per `#[method]`, holding the arguments and reply channel;
//! - `<Name>Ref`, the proxy, with one method per `#[method]` returning
//!   `impl Future<Output = Result<T, CallError<E>>> + Send`;
//! - the `Grain` implementation that dispatches requests, timers, reminders and the
//!   activation hook.

mod args;
mod method;
mod wire;

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;
use syn::ImplItem;
use syn::ItemImpl;
use syn::spanned::Spanned;

use crate::grain::args::Args;
use crate::grain::method::Delivery;
use crate::grain::method::Hook;
use crate::grain::method::Method;

/// Expand `#[grain(args)]` on `item`.
pub(crate) fn expand(args: TokenStream, mut item: ItemImpl) -> syn::Result<TokenStream> {
    let args = Args::parse(args)?;
    check_impl(&item)?;
    let name = grain_name(&item)?;
    let (methods, hooks) = collect(&mut item)?;

    let request = format_ident!("{name}Request");
    let proxy = format_ident!("{name}Ref");
    let request_enum = request_enum(&request, &methods);
    let proxy_type = proxy_type(&name, &proxy, &request, &methods);
    let grain_impl = grain_impl(&name, &request, &args, &methods, &hooks);

    Ok(quote! {
        #item
        #request_enum
        #proxy_type
        #grain_impl
    })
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
fn collect(item: &mut ItemImpl) -> syn::Result<(Vec<Method>, Hooks)> {
    let (mut methods, mut hooks) = (Vec::new(), Hooks::default());
    for impl_item in &mut item.items {
        let ImplItem::Fn(function) = impl_item else {
            continue;
        };
        if let Some(method) = Method::take(function)? {
            if methods.iter().any(|m: &Method| m.id == method.id) {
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

/// `pub enum <Name>Request { Method { args…, __reply: Replier<T, E> }, … }`.
fn request_enum(request: &syn::Ident, methods: &[Method]) -> TokenStream {
    let variants = methods.iter().map(|method| {
        let (variant, names, types) = (&method.variant, &method.arg_names, &method.arg_types);
        let (ok, err) = (&method.ok, &method.err);
        quote! {
            #variant { #( #names: #types, )* __reply: ::raftor::__private::Replier<#ok, #err> }
        }
    });
    let doc = format!(
        "A call to one of the methods of a [`{}`] grain.",
        proxy_target(request)
    );

    quote! {
        #[doc = #doc]
        // `allow`, not `expect`: whether the lint fires depends on the user's crate, and an
        // unfulfilled expectation in generated code would warn there.
        #[allow(dead_code, reason = "variants are built only by the proxy the user calls")]
        pub enum #request {
            #( #[doc(hidden)] #variants, )*
        }
    }
}

/// The grain name a `…Request` or `…Ref` identifier was built from.
fn proxy_target(ident: &syn::Ident) -> String {
    let text = ident.to_string();

    text.trim_end_matches("Request")
        .trim_end_matches("Ref")
        .to_owned()
}

/// `pub struct <Name>Ref`, its `Reference` implementation and its methods.
fn proxy_type(
    name: &syn::Ident,
    proxy: &syn::Ident,
    request: &syn::Ident,
    methods: &[Method],
) -> TokenStream {
    let private = quote!(::raftor::__private);
    let calls = methods.iter().map(|method| {
        let (fn_name, variant) = (&method.name, &method.variant);
        let (names, types) = (&method.arg_names, &method.arg_types);
        let (ok, err) = (&method.ok, &method.err);
        if method.delivery == Delivery::OneWay {
            let doc = format!(
                "Send [`{name}::{fn_name}`] to the grain without waiting for it to run. Sent \
                 from an exclusive turn, it leaves at that turn's commit point."
            );
            return quote! {
                #[doc = #doc]
                pub fn #fn_name(&self, #( #names: #types ),*)
                    -> ::core::result::Result<(), #private::CallError>
                {
                    self.0.tell(move |__reply| #request::#variant { #( #names, )* __reply })
                }
            };
        }

        let doc = format!("Call [`{name}::{fn_name}`] on the grain.");
        quote! {
            #[doc = #doc]
            pub fn #fn_name(&self, #( #names: #types ),*)
                -> impl ::core::future::Future<
                    Output = ::core::result::Result<#ok, #private::CallError<#err>>,
                > + ::core::marker::Send + 'static
            {
                self.0.invoke(move |__reply| #request::#variant { #( #names, )* __reply })
            }
        }
    });
    let doc = format!("A Grain Reference to a [`{name}`] grain.");

    quote! {
        #[doc = #doc]
        #[derive(Clone)]
        pub struct #proxy(#private::GrainRef<#name>);

        impl #private::Reference for #proxy {
            type Grain = #name;

            fn from_ref(inner: #private::GrainRef<#name>) -> Self {
                Self(inner)
            }
        }

        #[allow(dead_code, reason = "a grain may not call every method of its proxy")]
        impl #proxy {
            /// The grain this reference addresses.
            pub fn id(&self) -> &#private::GrainId {
                self.0.id()
            }

            #( #calls )*
        }
    }
}

/// `impl Grain for <Name>`.
fn grain_impl(
    name: &syn::Ident,
    request: &syn::Ident,
    args: &Args,
    methods: &[Method],
    hooks: &Hooks,
) -> TokenStream {
    let private = quote!(::raftor::__private);
    let Args {
        type_id,
        interface,
        version,
        min_version,
        state,
        parallel,
        unconfirmed,
        local,
        placement,
        immovable,
    } = args;
    let variants: Vec<_> = methods.iter().map(|m| &m.variant).collect();
    let kinds = methods.iter().map(Method::kind_tokens);
    let ids = methods.iter().map(|m| m.id);
    let dispatch = dispatch_fns(request, methods);
    let hooks = hook_fns(hooks);
    let wire = (!local).then(|| wire::wire_fns(request, methods));

    quote! {
        impl #private::Grain for #name {
            const TYPE_ID: #private::GrainTypeId = #private::GrainTypeId(#type_id);
            const INTERFACE_ID: #private::InterfaceId = #private::InterfaceId(#interface);
            const VERSION: u16 = #version;
            const MIN_VERSION: u16 = #min_version;
            const PARALLEL: bool = #parallel;
            const UNCONFIRMED: bool = #unconfirmed;
            const PLACEMENT: #private::Placement = #private::Placement::#placement;
            const IMMOVABLE: bool = #immovable;
            const LOCAL: bool = #local;

            type State = #state;
            type Request = #request;

            fn kind(request: &Self::Request) -> #private::TurnKind {
                match *request {
                    #( #request::#variants { .. } => #kinds, )*
                }
            }

            fn method_id(request: &Self::Request) -> #private::MethodId {
                match *request {
                    #( #request::#variants { .. } => #private::MethodId(#ids), )*
                }
            }

            fn fail(request: Self::Request, error: #private::CallError) {
                match request {
                    #( #request::#variants { __reply, .. } => {
                        // The caller may have stopped waiting; then nobody needs the error.
                        __reply.send(::core::result::Result::Err(error.widen())).ok();
                    } )*
                }
            }

            #dispatch

            #hooks
            #wire
        }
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
fn dispatch_fns(request: &syn::Ident, methods: &[Method]) -> TokenStream {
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
