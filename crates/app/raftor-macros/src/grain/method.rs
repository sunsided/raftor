//! `#[method(id = n)]`, `#[method(id = n, one_way)]`, `#[timer]` and `#[activate]` functions
//! inside a grain's `impl`.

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

/// One grain method.
pub(crate) struct Method {
    /// The function name, also the proxy method's name.
    pub(crate) name: syn::Ident,
    /// The request variant: the name in `UpperCamelCase`.
    pub(crate) variant: syn::Ident,
    /// The stable method id.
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
}

impl Method {
    /// Parse `function` if it carries `#[method(id = n)]`, removing the attribute.
    pub(crate) fn take(function: &mut ImplItemFn) -> syn::Result<Option<Self>> {
        let Some(position) = function
            .attrs
            .iter()
            .position(|a| a.path().is_ident("method"))
        else {
            return Ok(None);
        };
        let attr = function.attrs.remove(position);
        allow_unused_self(function);
        function.attrs.push(syn::parse_quote!(
            #[allow(clippy::needless_pass_by_value, reason = "calls move arguments into the turn")]
        ));
        if matches!(attr.meta, syn::Meta::Path(_)) {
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

        let sig = &function.sig;
        let exclusive = receiver(sig)?;
        let (arg_names, arg_types) = arguments(sig)?;
        let (ok, err, fallible) = outcome(&sig.output);
        if one_way && !matches!(sig.output, ReturnType::Default) {
            return Err(syn::Error::new(
                sig.output.span(),
                "a one-way method returns nothing: nobody waits for its result",
            ));
        }

        Ok(Some(Self {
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
        }))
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
    pub(crate) fn dispatch_arm(&self, request: &syn::Ident) -> TokenStream {
        let (name, variant, names) = (&self.name, &self.variant, &self.arg_names);
        let ctx = if self.exclusive {
            quote!(ctx)
        } else {
            quote!(&ctx)
        };
        let result = if self.fallible {
            quote!(out.map_err(::raftor::__private::CallError::Application))
        } else {
            quote!(::core::result::Result::Ok(out))
        };

        let call = awaited(
            quote!(Self::#name(self, #ctx, #( #names ),*)),
            self.is_async,
        );

        quote! {
            #request::#variant { #( #names, )* __reply } => ::std::boxed::Box::pin(async move {
                let out = #call;
                ::raftor::__private::reply(__reply, #result)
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

/// The arguments after `self` and the context: names and owned types.
fn arguments(sig: &syn::Signature) -> syn::Result<(Vec<syn::Ident>, Vec<Type>)> {
    if sig.inputs.len() < 2 {
        return Err(syn::Error::new(
            sig.span(),
            "the second parameter is the turn's context",
        ));
    }

    let mut names = Vec::new();
    let mut types = Vec::new();
    for input in sig.inputs.iter().skip(2) {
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
