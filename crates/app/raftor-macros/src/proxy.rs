//! What callers of a grain type see: `<Name>Request`, one tuple variant per method holding
//! its arguments and reply channel, and `<Name>Ref`, the proxy, with its `Reference`
//! implementation. Generated from an `#[interface]` trait, or from a `#[grain]` impl block
//! that declares its interface itself.

mod wire;

use proc_macro2::TokenStream;
use quote::quote;

use crate::method::Delivery;
use crate::method::Method;

/// The ids and flags of an interface.
#[derive(Clone)]
pub(crate) struct Ids {
    /// The grain type the interface's calls go to.
    pub(crate) grain_type: u32,
    /// The interface id.
    pub(crate) interface: u32,
    /// The interface version.
    pub(crate) version: u16,
    /// Whether calls never leave their node.
    pub(crate) local: bool,
}

/// The request enum and the proxy of one interface.
pub(crate) struct Proxy<'a> {
    /// The visibility of both.
    pub(crate) vis: &'a syn::Visibility,
    /// `<Name>Request`.
    pub(crate) request: syn::Ident,
    /// `<Name>Ref`.
    pub(crate) reference: syn::Ident,
    /// The proxy's doc attributes.
    pub(crate) docs: TokenStream,
    /// The interface's ids.
    pub(crate) ids: Ids,
    /// The methods, each with its doc attributes.
    pub(crate) methods: &'a [Method],
}

impl Proxy<'_> {
    /// Generate the request enum, the proxy and its `Reference` implementation.
    pub(crate) fn expand(&self) -> TokenStream {
        let request_enum = self.request_enum();
        let proxy_type = self.proxy_type();
        let reference = self.reference_impl();

        quote! {
            #request_enum
            #proxy_type
            #reference
        }
    }

    /// `<vis> enum <Name>Request { Method(args…, Replier<T, E>), … }`.
    fn request_enum(&self) -> TokenStream {
        let Self {
            vis,
            request,
            reference: proxy,
            methods,
            ..
        } = self;
        let variants = methods.iter().map(|method| {
            let (variant, types) = (&method.variant, &method.arg_types);
            let (ok, err) = (&method.ok, &method.err);
            quote! {
                #variant( #( #types, )* ::raftor::__private::Replier<#ok, #err> )
            }
        });
        let doc = format!("A call through a [`{proxy}`].");

        quote! {
            #[doc = #doc]
            // `allow`, not `expect`: whether the lint fires depends on the user's crate, and an
            // unfulfilled expectation in generated code would warn there.
            #[allow(dead_code, reason = "variants are built only by the proxy the user calls")]
            #vis enum #request {
                #( #[doc(hidden)] #variants, )*
            }
        }
    }

    /// `<vis> struct <Name>Ref` and its call methods.
    fn proxy_type(&self) -> TokenStream {
        let private = quote!(::raftor::__private);
        let Self {
            vis,
            request,
            reference: proxy,
            docs,
            methods,
            ..
        } = self;
        let calls = methods.iter().map(|method| call_method(request, method));

        quote! {
            #docs
            #[derive(Clone)]
            #vis struct #proxy(#private::GrainRef<#proxy>);

            #[allow(dead_code, reason = "a caller may not call every method of its proxy")]
            impl #proxy {
                /// The grain this reference addresses.
                pub fn id(&self) -> &#private::GrainId {
                    self.0.id()
                }

                #( #calls )*
            }
        }
    }

    /// `impl Reference for <Name>Ref`.
    fn reference_impl(&self) -> TokenStream {
        let private = quote!(::raftor::__private);
        let Self {
            request,
            reference: proxy,
            ids,
            methods,
            ..
        } = self;
        let Ids {
            grain_type,
            interface,
            version,
            local,
        } = ids;
        let variants: Vec<_> = methods.iter().map(|m| &m.variant).collect();
        let method_ids = methods.iter().map(|m| m.id);
        let wire = (!local).then(|| wire::wire_fns(request, methods));

        quote! {
            impl #private::Reference for #proxy {
                const GRAIN_TYPE: #private::GrainTypeId = #private::GrainTypeId(#grain_type);
                const INTERFACE_ID: #private::InterfaceId = #private::InterfaceId(#interface);
                const VERSION: u16 = #version;
                const LOCAL: bool = #local;

                type Request = #request;

                fn from_ref(inner: #private::GrainRef<Self>) -> Self {
                    Self(inner)
                }

                fn method_id(request: &Self::Request) -> #private::MethodId {
                    match *request {
                        #( #request::#variants(..) => #private::MethodId(#method_ids), )*
                    }
                }

                fn fail(request: Self::Request, error: #private::CallError) {
                    match request {
                        #( #request::#variants(.., __reply) => {
                            // The caller may have stopped waiting; then nobody needs the error.
                            __reply.send(::core::result::Result::Err(error.widen())).ok();
                        } )*
                    }
                }

                #wire
            }
        }
    }
}

/// The proxy method that calls `method`: it waits for the reply, or sends one-way.
fn call_method(request: &syn::Ident, method: &Method) -> TokenStream {
    let (fn_name, variant, docs) = (&method.name, &method.variant, &method.docs);
    let (names, types) = (&method.arg_names, &method.arg_types);
    let make = quote!(move |__reply| #request::#variant( #( #names, )* __reply ));
    let body = match method.delivery {
        Delivery::OneWay => one_way_body(&make),
        Delivery::Reply => reply_body(method, &make),
    };

    quote! {
        #( #docs )*
        pub fn #fn_name(&self, #( #names: #types ),*) #body
    }
}

/// The return type and body of a one-way proxy method, which queues the request `make`
/// builds.
fn one_way_body(make: &TokenStream) -> TokenStream {
    quote! {
        -> ::core::result::Result<(), ::raftor::__private::CallError> {
            self.0.tell(#make)
        }
    }
}

/// The return type and body of a proxy method that waits for `method`'s reply to the
/// request `make` builds.
fn reply_body(method: &Method, make: &TokenStream) -> TokenStream {
    let (ok, err) = (&method.ok, &method.err);
    quote! {
        -> impl ::core::future::Future<
            Output = ::core::result::Result<#ok, ::raftor::__private::CallError<#err>>,
        > + ::core::marker::Send + 'static {
            self.0.invoke(#make)
        }
    }
}
