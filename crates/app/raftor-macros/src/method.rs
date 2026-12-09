//! `#[method(id = n)]` and `#[method(id = n, one_way)]` functions in a grain's `impl` or an
//! interface trait, bare `#[method]` in an implementation of an interface, and the
//! `#[timer]`, `#[activate]` and other hooks of a grain.

use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;
use syn::FnArg;
use syn::GenericArgument;
use syn::ImplItemFn;
use syn::LitInt;
use syn::Pat;
use syn::PathArguments;
use syn::ReturnType;
use syn::Type;
use syn::spanned::Spanned;

/// How a method's caller receives its result.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Delivery {
    /// The caller waits for the reply.
    Reply,
    /// `one_way`: the caller sends and does not wait; the method returns nothing.
    OneWay,
}

/// Where a `#[method]` is declared, which decides what it must say.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    /// In a `#[grain]` impl block that declares its interface: `id = n`, maybe `one_way`.
    Grain,
    /// In an `#[interface]` trait: `id = n`, maybe `one_way`; `&self` and no context.
    Interface,
    /// In a `#[grain(implements = …)]` impl block: bare, since the interface has the id.
    Implementation,
}

/// One grain method.
pub(crate) struct Method {
    /// The function name, also the proxy method's name.
    pub(crate) name: syn::Ident,
    /// The request variant: the name in `UpperCamelCase`.
    pub(crate) variant: syn::Ident,
    /// The stable method id; 0 in an implementation, which takes it from the interface.
    pub(crate) id: u16,
    /// `&mut self` (exclusive turn) rather than `&self` (shared turn).
    pub(crate) exclusive: bool,
    /// Argument names after `self` and the context.
    pub(crate) arg_names: Vec<syn::Ident>,
    /// Argument types, matching `arg_names`.
    pub(crate) arg_types: Vec<Type>,
    /// The success type: `T` of `Result<T, E>`, or the whole return type.
    pub(crate) ok: TokenStream,
    /// The method's error type: `E` of `Result<T, E>`, or `Infallible`.
    pub(crate) err: TokenStream,
    /// Whether the method returns `Result<T, E>`.
    pub(crate) fallible: bool,
    /// Whether callers wait for a reply or send one-way.
    pub(crate) delivery: Delivery,
    /// Whether the method is `async fn` (its result must be awaited).
    is_async: bool,
    /// The doc attributes of the proxy method that calls it.
    pub(crate) docs: Vec<syn::Attribute>,
}

impl Method {
    /// Parse `function`, in a grain's or an implementation's `impl`, if it carries
    /// `#[method]`, removing the attribute.
    pub(crate) fn take(function: &mut ImplItemFn, source: Source) -> syn::Result<Option<Self>> {
        let Some(attr) = take_attr(&mut function.attrs) else {
            return Ok(None);
        };
        allow_unused_self(function);
        function.attrs.push(syn::parse_quote!(
            #[allow(clippy::needless_pass_by_value, reason = "calls move arguments into the turn")]
        ));

        Self::parse(&attr, &function.sig, source).map(Some)
    }

    /// Parse `function`, in an interface trait, if it carries `#[method(id = n)]`.
    pub(crate) fn take_trait(function: &mut syn::TraitItemFn) -> syn::Result<Option<Self>> {
        let Some(attr) = take_attr(&mut function.attrs) else {
            return Ok(None);
        };
        if let Some(body) = &function.default {
            return Err(syn::Error::new(
                body.span(),
                "an interface method has no body: the grain implements it",
            ));
        }

        let mut method = Self::parse(&attr, &function.sig, Source::Interface)?;
        method.docs = (function.attrs.iter())
            .filter(|a| a.path().is_ident("doc"))
            .cloned()
            .collect();

        Ok(Some(method))
    }

    /// Parse `attr`, a `#[method]` attribute, and `sig`, declared in `source`.
    fn parse(attr: &syn::Attribute, sig: &syn::Signature, source: Source) -> syn::Result<Self> {
        let (id, one_way) = method_args(attr, source)?;
        let exclusive = receiver(sig)?;
        if source == Source::Interface && exclusive {
            return Err(syn::Error::new(
                sig.span(),
                "interface methods take `&self`: the implementation picks the turn kind",
            ));
        }
        let (arg_names, arg_types) = arguments(sig, source)?;
        let (ok, err, fallible) = outcome(&sig.output);
        if one_way && !matches!(sig.output, ReturnType::Default) {
            return Err(syn::Error::new(
                sig.output.span(),
                "a one-way method returns nothing: nobody waits for its result",
            ));
        }

        Ok(Self {
            name: sig.ident.clone(),
            variant: format_ident!("{}", camel_case(&sig.ident.to_string())),
            id,
            exclusive,
            arg_names,
            arg_types,
            ok,
            err,
            fallible,
            delivery: if one_way {
                Delivery::OneWay
            } else {
                Delivery::Reply
            },
            is_async: sig.asyncness.is_some(),
            docs: Vec::new(),
        })
    }

    /// `TurnKind::Exclusive` or `TurnKind::Shared`.
    pub(crate) fn kind_tokens(&self) -> TokenStream {
        if self.exclusive {
            quote!(::raftor::__private::TurnKind::Exclusive)
        } else {
            quote!(::raftor::__private::TurnKind::Shared)
        }
    }

    /// The `match` arm that runs this method for its request variant and holds the reply.
    pub(crate) fn dispatch_arm(&self, request: &syn::Path) -> TokenStream {
        let (name, variant, names) = (&self.name, &self.variant, &self.arg_names);
        let ctx = if self.exclusive {
            quote!(ctx)
        } else {
            quote!(&ctx)
        };
        let held = if self.fallible {
            quote!(::raftor::__private::reply(
                __reply,
                out.map_err(::raftor::__private::CallError::Application),
            ))
        } else {
            quote!(::raftor::__private::reply_ok(__reply, out))
        };

        let call = awaited(
            quote!(Self::#name(self, #ctx, #( #names ),*)),
            self.is_async,
        );

        quote! {
            #request::#variant( #( #names, )* __reply ) => ::std::boxed::Box::pin(async move {
                let out = #call;
                #held
            }),
        }
    }
}

/// A `#[timer]`, `#[reminder]`, `#[activate]`, `#[dehydrate]` or `#[rehydrate]` hook.
pub(crate) struct Hook {
    /// The function name.
    name: syn::Ident,
    /// Whether the hook is `async fn`.
    is_async: bool,
}

impl Hook {
    /// Parse `function` if it carries `#[<kind>]`, removing the attribute.
    pub(crate) fn take(function: &mut ImplItemFn, kind: &str) -> syn::Result<Option<Self>> {
        let Some(position) = function.attrs.iter().position(|a| a.path().is_ident(kind)) else {
            return Ok(None);
        };
        function.attrs.remove(position);
        allow_unused_self(function);
        if kind == "activate" {
            function.attrs.push(syn::parse_quote!(
                #[allow(clippy::unnecessary_wraps, reason = "the hook's signature is fixed")]
            ));
        }
        if !receiver(&function.sig)? {
            return Err(syn::Error::new(
                function.sig.span(),
                format!("#[{kind}] runs as an exclusive turn and takes `&mut self`"),
            ));
        }

        let migrating = kind == "dehydrate" || kind == "rehydrate";
        if migrating && function.sig.asyncness.is_some() {
            return Err(syn::Error::new(
                function.sig.span(),
                format!("#[{kind}] runs while the activation moves and cannot be `async`"),
            ));
        }

        Ok(Some(Self {
            name: function.sig.ident.clone(),
            is_async: function.sig.asyncness.is_some(),
        }))
    }

    /// `Grain::timer`, calling the hook with the timer's name.
    pub(crate) fn timer_fn(&self) -> TokenStream {
        let name = &self.name;
        let call = awaited(quote!(Self::#name(self, ctx, name)), self.is_async);
        quote! {
            fn timer<'a, 'b: 'a>(
                &'a mut self,
                ctx: &'a mut ::raftor::__private::ExclusiveContext<'b, Self>,
                name: &'static str,
            ) -> ::raftor::__private::BoxFuture<'a, ()> {
                ::std::boxed::Box::pin(async move { #call })
            }
        }
    }

    /// `Grain::reminder`, calling the hook with the reminder's name and missed ticks.
    pub(crate) fn reminder_fn(&self) -> TokenStream {
        let name = &self.name;
        let call = awaited(quote!(Self::#name(self, ctx, name, missed)), self.is_async);
        quote! {
            fn reminder<'a, 'b: 'a>(
                &'a mut self,
                ctx: &'a mut ::raftor::__private::ExclusiveContext<'b, Self>,
                name: &'a str,
                missed: u64,
            ) -> ::raftor::__private::BoxFuture<'a, ()> {
                ::std::boxed::Box::pin(async move { #call })
            }
        }
    }

    /// `Grain::dehydrate`, calling the hook, which returns the migration context.
    pub(crate) fn dehydrate_fn(&self) -> TokenStream {
        let name = &self.name;
        quote! {
            fn dehydrate(&mut self) -> ::std::vec::Vec<u8> {
                Self::#name(self)
            }
        }
    }

    /// `Grain::rehydrate`, calling the hook with the migration context.
    pub(crate) fn rehydrate_fn(&self) -> TokenStream {
        let name = &self.name;
        quote! {
            fn rehydrate(&mut self, context: &[u8]) {
                Self::#name(self, context)
            }
        }
    }

    /// `Grain::activate`, calling the hook.
    pub(crate) fn activate_fn(&self) -> TokenStream {
        let name = &self.name;
        let call = awaited(quote!(Self::#name(self, ctx)), self.is_async);
        quote! {
            fn activate<'a, 'b: 'a>(
                &'a mut self,
                ctx: &'a mut ::raftor::__private::ExclusiveContext<'b, Self>,
            ) -> ::raftor::__private::BoxFuture<
                'a,
                ::core::result::Result<(), ::std::string::String>,
            > {
                ::std::boxed::Box::pin(async move { #call })
            }
        }
    }
}

/// Allow a grain function not to use its receiver: `&mut self` or `&self` selects the turn
/// kind even when all data lives in the context's state.
fn allow_unused_self(function: &mut ImplItemFn) {
    function.attrs.push(syn::parse_quote!(
        #[allow(clippy::unused_self, reason = "the receiver selects the turn kind")]
    ));
}

/// `call`, followed by `.await` when the function is `async`.
fn awaited(call: TokenStream, is_async: bool) -> TokenStream {
    if is_async { quote!(#call.await) } else { call }
}

/// Whether the method takes `&mut self` (`true`) or `&self` (`false`).
fn receiver(sig: &syn::Signature) -> syn::Result<bool> {
    match sig.inputs.first() {
        Some(FnArg::Receiver(syn::Receiver {
            kind: syn::ReceiverKind::Reference(_, _, mutability),
            ..
        })) => Ok(mutability.is_some()),
        _ => Err(syn::Error::new(
            sig.span(),
            "grain methods take `&mut self` (exclusive) or `&self` (shared), then a context",
        )),
    }
}

/// Take the `#[method]` attribute out of `attrs`, if there is one.
fn take_attr(attrs: &mut Vec<syn::Attribute>) -> Option<syn::Attribute> {
    let position = attrs.iter().position(|a| a.path().is_ident("method"))?;

    Some(attrs.remove(position))
}

/// The id and `one_way` flag `attr` gives. An implementation's `#[method]` is bare: the
/// interface gives both.
fn method_args(attr: &syn::Attribute, source: Source) -> syn::Result<(u16, bool)> {
    let bare = matches!(attr.meta, syn::Meta::Path(_));
    if source == Source::Implementation {
        if !bare {
            return Err(syn::Error::new(
                attr.span(),
                "an implementation's #[method] is bare: its id and `one_way` come from the \
                 interface",
            ));
        }
        return Ok((0, false));
    }
    if bare {
        return Err(syn::Error::new(attr.span(), "#[method] needs `id = n`"));
    }

    let (mut id, mut one_way) = (None, false);
    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("one_way") {
            one_way = true;
            return Ok(());
        }
        if !meta.path.is_ident("id") {
            return Err(meta.error("expected `id = n` or `one_way`"));
        }
        let lit: LitInt = meta.value()?.parse()?;
        id = Some(lit.base10_parse()?);
        Ok(())
    })?;
    let id = id.ok_or_else(|| syn::Error::new(attr.span(), "#[method] needs `id = n`"))?;

    Ok((id, one_way))
}

/// The arguments after `self` and, outside interfaces, the context: names and owned types.
fn arguments(sig: &syn::Signature, source: Source) -> syn::Result<(Vec<syn::Ident>, Vec<Type>)> {
    let skip = if source == Source::Interface { 1 } else { 2 };
    if sig.inputs.len() < skip {
        return Err(syn::Error::new(
            sig.span(),
            "the second parameter is the turn's context",
        ));
    }

    let mut names = Vec::new();
    let mut types = Vec::new();
    for input in sig.inputs.iter().skip(skip) {
        let FnArg::Typed(arg) = input else {
            unreachable!("receiver comes first")
        };
        let Pat::Ident(pat) = &*arg.pat else {
            return Err(syn::Error::new(
                arg.pat.span(),
                "use a plain name for arguments",
            ));
        };
        if matches!(*arg.ty, Type::Reference(_)) {
            return Err(syn::Error::new(
                arg.ty.span(),
                "arguments are moved to the grain; use owned types",
            ));
        }

        names.push(pat.ident.clone());
        types.push((*arg.ty).clone());
    }

    Ok((names, types))
}

/// Split the return type into success and error types, recognising `Result<T, E>` by name.
fn outcome(output: &ReturnType) -> (TokenStream, TokenStream, bool) {
    let infallible = quote!(::core::convert::Infallible);
    let ty = match output {
        ReturnType::Default => return (quote!(()), infallible, false),
        ReturnType::Type(_, ty) => ty,
    };
    if let Some((ok, err)) = result_arguments(ty) {
        return (quote!(#ok), quote!(#err), true);
    }

    (quote!(#ty), infallible, false)
}

/// `T` and `E` of a type spelled `Result<T, E>` (any path ending in `Result`).
fn result_arguments(ty: &Type) -> Option<(&Type, &Type)> {
    let Type::Path(path) = ty else { return None };
    let last = path.path.segments.last()?;
    let PathArguments::AngleBracketed(args) = &last.arguments else {
        return None;
    };
    if last.ident != "Result" {
        return None;
    }

    let mut generics = args.args.iter();
    match (generics.next(), generics.next(), generics.next()) {
        (Some(GenericArgument::Type(ok)), Some(GenericArgument::Type(err)), None) => {
            Some((ok, err))
        }
        _ => None,
    }
}

/// `snake_case` to `UpperCamelCase`.
fn camel_case(snake: &str) -> String {
    snake
        .split('_')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(chars).collect::<String>()
            })
        })
        .collect()
}
