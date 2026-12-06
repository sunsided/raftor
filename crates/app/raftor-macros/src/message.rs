//! `#[derive(Message)]`.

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

/// Build the `Message` implementation for a struct with named, numbered fields.
fn expand_checked(input: &DeriveInput) -> syn::Result<TokenStream> {
    let Data::Struct(data) = &input.data else {
        return Err(syn::Error::new(
            input.span(),
            "Message derives only for structs",
        ));
    };
    let fields = match &data.fields {
        Fields::Named(named) => named.named.iter().collect(),
        Fields::Unit => Vec::new(),
        Fields::Unnamed(_) => {
            return Err(syn::Error::new(
                data.fields.span(),
                "Message needs named fields, each with #[id(n)]",
            ));
        }
    };

    let mut ids = Vec::new();
    let mut names = Vec::new();
    for field in fields {
        let id = field_id(field)?;
        if ids.contains(&id) {
            return Err(syn::Error::new(
                field.span(),
                format!("field id {id} used twice"),
            ));
        }

        ids.push(id);
        names.push(field.ident.clone().expect("named field"));
    }

    let name = &input.ident;
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    let codec = quote!(::raftor::__private::codec);

    Ok(quote! {
        impl #impl_generics #codec::Message for #name #type_generics #where_clause {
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
    })
}

/// The `n` of a field's `#[id(n)]`.
fn field_id(field: &syn::Field) -> syn::Result<u32> {
    let attr = field
        .attrs
        .iter()
        .find(|attr| attr.path().is_ident("id"))
        .ok_or_else(|| syn::Error::new(field.span(), "every field needs #[id(n)]"))?;
    let lit: LitInt = attr.parse_args()?;
    let id: u32 = lit.base10_parse()?;
    if id == 0 {
        return Err(syn::Error::new(lit.span(), "field ids start at 1"));
    }

    Ok(id)
}
