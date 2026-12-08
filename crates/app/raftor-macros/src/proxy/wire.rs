//! `Reference::encode_call` and `Reference::call_encoded`: a grain type's calls as bytes, for
//! calls from other nodes and clients. Not generated for `local` grain types.

use proc_macro2::TokenStream;
use quote::quote;

use crate::method::Delivery;
use crate::method::Method;

/// Both functions for the proxy whose request enum is `request`.
pub(crate) fn wire_fns(request: &syn::Ident, methods: &[Method]) -> TokenStream {
    let private = quote!(::raftor::__private);
    let encode_arms = methods.iter().map(|m| encode_arm(request, m));
    let call_arms = methods.iter().map(|m| call_arm(request, m));
    let encode_body = if methods.is_empty() {
        quote!(match request {})
    } else {
        quote!(::core::option::Option::Some(match request { #( #encode_arms )* }))
    };

    quote! {
        fn encode_call(request: Self::Request) -> ::core::option::Option<#private::wire::EncodedCall> {
            #encode_body
        }

        fn call_encoded(
            target: #private::GrainRef<Self>,
            method: #private::MethodId,
            args: &[u8],
        ) -> #private::BoxFuture<'static, ::std::vec::Vec<u8>> {
            match method.0 {
                #( #call_arms )*
                _ => ::std::boxed::Box::pin(::core::future::ready(
                    #private::wire::encode_failure(#private::CallError::VersionMismatch),
                )),
            }
        }
    }
}

/// The `encode_call` arm of `method`: encode its arguments, keep its reply channel.
fn encode_arm(request: &syn::Ident, method: &Method) -> TokenStream {
    let private = quote!(::raftor::__private);
    let (variant, id, names) = (&method.variant, method.id, &method.arg_names);
    let indices = (0u32..).take(names.len());

    quote! {
        #request::#variant( #( #names, )* __reply ) => {
            let mut args = ::std::vec::Vec::new();
            #( #private::wire::encode_arg(&#names, #indices, &mut args); )*
            #private::wire::EncodedCall::new(#private::MethodId(#id), args, __reply)
        }
    }
}

/// The `call_encoded` arm of `method`: decode its arguments, call it on `target`, encode the
/// reply.
fn call_arm(request: &syn::Ident, method: &Method) -> TokenStream {
    let private = quote!(::raftor::__private);
    let (variant, id) = (&method.variant, method.id);
    let (names, types) = (&method.arg_names, &method.arg_types);
    let indices: Vec<u32> = (0u32..).take(names.len()).collect();
    let merge = merge_closure(names, &indices);
    let make = quote!(move |__reply| #request::#variant( #( #names, )* __reply ));
    let run = run(method.delivery, &make);

    quote! {
        #id => {
            #( let mut #names: ::core::option::Option<#types> = ::core::option::Option::None; )*
            let decoded = #private::wire::decode_args(args, #merge).and_then(|()| {
                ::core::result::Result::Ok(( #( #private::wire::take_arg(#names, #indices)?, )* ))
            });
            let ( #( #names, )* ) = match decoded {
                ::core::result::Result::Ok(decoded) => decoded,
                ::core::result::Result::Err(error) => {
                    return ::std::boxed::Box::pin(::core::future::ready(
                        #private::wire::encode_failure(#private::CallError::Transport(
                            ::std::format!("arguments: {error}"),
                        )),
                    ));
                }
            };
            #run
        }
    }
}

/// The closure that merges each argument field into its `Option` slot.
fn merge_closure(names: &[syn::Ident], indices: &[u32]) -> TokenStream {
    let private = quote!(::raftor::__private);
    if names.is_empty() {
        return quote!(|_, _, _| ::core::result::Result::Ok(false));
    }

    let field_ids = indices.iter().map(|index| index.saturating_add(1));
    quote! {
        |id, wire, input| match id {
            #( #field_ids => #private::wire::merge_arg(&mut #names, id, wire, input), )*
            _ => ::core::result::Result::Ok(false),
        }
    }
}

/// Run the request `make` builds on `target` and encode the reply: awaited for a call,
/// at once for a one-way message.
fn run(delivery: Delivery, make: &TokenStream) -> TokenStream {
    let private = quote!(::raftor::__private);
    match delivery {
        Delivery::Reply => quote! {
            let call = target.invoke(#make);
            ::std::boxed::Box::pin(async move { #private::wire::encode_reply(&call.await) })
        },
        Delivery::OneWay => quote! {
            let sent = target.tell(#make);
            ::std::boxed::Box::pin(::core::future::ready(
                #private::wire::encode_reply::<(), ::core::convert::Infallible>(&sent),
            ))
        },
    }
}
