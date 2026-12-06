//! `#[derive(Message)]`.

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::quote;
use syn::Data;
use syn::DeriveInput;
use syn::Fields;
use syn::LitInt;
use syn::spanned::Spanned;

/// Expand the derive, or the compile error that explains why it cannot apply.
pub(crate) fn expand(input: &DeriveInput) -> TokenStream {
    expand_checked(input).unwrap_or_else(syn::Error::into_compile_error)
}

/// Build the implementation: `Message` for a struct, `Value` for an enum.
fn expand_checked(input: &DeriveInput) -> syn::Result<TokenStream> {
    match &input.data {
        Data::Struct(data) => expand_struct(input, &data.fields),
        Data::Enum(data) => expand_enum(input, data),
        Data::Union(_) => Err(syn::Error::new(
            input.span(),
            "Message derives only for structs and enums",
        )),
    }
}

/// The ids, names and types of `fields`, which must be named (or absent) and each carry
/// `#[id(n)]`.
struct Numbered {
    /// Each field's `#[id(n)]`.
    ids: Vec<u32>,
    /// Each field's name.
    names: Vec<syn::Ident>,
    /// Each field's type.
    types: Vec<syn::Type>,
}

impl Numbered {
    /// Read and check `fields`.
    fn of(fields: &Fields) -> syn::Result<Self> {
        let fields: Vec<&syn::Field> = match fields {
            Fields::Named(named) => named.named.iter().collect(),
            Fields::Unit => Vec::new(),
            Fields::Unnamed(_) => {
                return Err(syn::Error::new(
                    fields.span(),
                    "Message needs named fields, each with #[id(n)]",
                ));
            }
        };

        let mut numbered = Self {
            ids: Vec::new(),
            names: Vec::new(),
            types: Vec::new(),
        };
        for field in fields {
            let id = attr_id(&field.attrs, field.span(), "every field needs #[id(n)]")?;
            if numbered.ids.contains(&id) {
                return Err(syn::Error::new(
                    field.span(),
                    format!("field id {id} used twice"),
                ));
            }

            numbered.ids.push(id);
            numbered
                .names
                .push(field.ident.clone().expect("named field"));
            numbered.types.push(field.ty.clone());
        }

        Ok(numbered)
    }
}

/// `impl Message` for a struct with named, numbered fields.
fn expand_struct(input: &DeriveInput, fields: &Fields) -> syn::Result<TokenStream> {
    let Numbered { ids, names, .. } = Numbered::of(fields)?;
    let name = &input.ident;
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    let codec = quote!(::raftor::__private::codec);
    let body = message_body(&ids, &names, &codec);

    Ok(quote! {
        impl #impl_generics #codec::Message for #name #type_generics #where_clause {
            #body
        }
    })
}

/// The two methods of a `Message` implementation over the fields `names`, numbered `ids`.
fn message_body(ids: &[u32], names: &[syn::Ident], codec: &TokenStream) -> TokenStream {
    quote! {
        fn encode_fields(&self, buf: &mut ::std::vec::Vec<u8>) {
            #( #codec::Field::encode_field(&self.#names, #ids, buf); )*
        }

        fn merge_field(
            &mut self,
            id: u32,
            wire: #codec::Wire,
            input: &mut &[u8],
        ) -> ::core::result::Result<bool, #codec::DecodeError> {
            match id {
                #( #ids => #codec::Field::merge(&mut self.#names, id, wire, input).map(|()| true), )*
                _ => ::core::result::Result::Ok(false),
            }
        }
    }
}

/// The `n` of the `#[id(n)]` among `attrs`; `missing` is the error without one.
fn attr_id(attrs: &[syn::Attribute], span: Span, missing: &str) -> syn::Result<u32> {
    let attr = attrs
        .iter()
        .find(|attr| attr.path().is_ident("id"))
        .ok_or_else(|| syn::Error::new(span, missing))?;
    let lit: LitInt = attr.parse_args()?;
    let id: u32 = lit.base10_parse()?;
    if id == 0 {
        return Err(syn::Error::new(lit.span(), "ids start at 1"));
    }

    Ok(id)
}

/// One enum variant, numbered.
struct Variant {
    /// Its `#[id(n)]`.
    id: u32,
    /// Its name.
    name: syn::Ident,
    /// Its fields; none for a unit variant.
    fields: Numbered,
}

/// `impl Value` for an enum whose variants are unit or have named fields, all numbered.
fn expand_enum(input: &DeriveInput, data: &syn::DataEnum) -> syn::Result<TokenStream> {
    if !input.generics.params.is_empty() {
        return Err(syn::Error::new(
            input.generics.span(),
            "Message derives only for enums without generics",
        ));
    }

    let mut variants: Vec<Variant> = Vec::new();
    for variant in &data.variants {
        let id = attr_id(
            &variant.attrs,
            variant.span(),
            "every variant needs #[id(n)]",
        )?;
        if variants.iter().any(|v| v.id == id) {
            return Err(syn::Error::new(
                variant.span(),
                format!("variant id {id} used twice"),
            ));
        }

        let fields = Numbered::of(&variant.fields)?;
        variants.push(Variant {
            id,
            name: variant.ident.clone(),
            fields,
        });
    }

    let name = &input.ident;
    let codec = quote!(::raftor::__private::codec);
    let encode_arms = variants.iter().map(|v| encode_arm(v, &codec));
    let decode_arms = variants.iter().map(|v| decode_arm(v, &codec));

    Ok(quote! {
        impl #codec::Value for #name {
            const WIRE: #codec::Wire = #codec::Wire::Len;

            fn encode_value(&self, buf: &mut ::std::vec::Vec<u8>) {
                let mut body = ::std::vec::Vec::new();
                let id: u32 = match self {
                    #( #encode_arms )*
                };
                #codec::encode_variant(id, &body, buf);
            }

            fn decode_value(input: &mut &[u8]) -> ::core::result::Result<Self, #codec::DecodeError> {
                let (id, body) = #codec::decode_variant(input)?;
                match id {
                    #( #decode_arms )*
                    other => ::core::result::Result::Err(#codec::DecodeError::UnknownVariant(other)),
                }
            }

            fn is_default(&self) -> bool {
                false
            }
        }
    })
}

/// The `encode_value` arm of one variant: encode its fields into `body`, yield its id.
fn encode_arm(variant: &Variant, codec: &TokenStream) -> TokenStream {
    let (id, name) = (variant.id, &variant.name);
    let Numbered { ids, names, .. } = &variant.fields;

    quote! {
        Self::#name { #( #names, )* } => {
            #( #codec::Field::encode_field(#names, #ids, &mut body); )*
            #id
        }
    }
}

/// The `decode_value` arm of one variant: decode its fields from `body` through a local
/// struct, missing ones as their default.
fn decode_arm(variant: &Variant, codec: &TokenStream) -> TokenStream {
    let (id, name) = (variant.id, &variant.name);
    let Numbered { ids, names, types } = &variant.fields;
    let body = message_body(ids, names, codec);

    quote! {
        #id => {
            #[doc = "The fields of one variant, decoded like a message."]
            #[derive(Default)]
            struct Body { #( #[doc = "A field of the variant."] #names: #types, )* }

            impl #codec::Message for Body {
                #body
            }

            let Body { #( #names, )* } = <Body as #codec::Message>::decode(body)?;
            ::core::result::Result::Ok(Self::#name { #( #names, )* })
        }
    }
}
