use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{Expr, Ident, ImplItem, Item, ItemImpl, ItemStruct, Token, Type};

use crate::expand_tool_list;

pub(crate) struct AgentArgs {
    instructions: Option<Expr>,
    output: Option<Type>,
    tools: Option<Vec<Expr>>,
    middleware: Option<Vec<Expr>>,
    provider: Option<Expr>,
    model: Option<Expr>,
    max_steps: Option<Expr>,
    max_tokens: Option<Expr>,
    temperature: Option<Expr>,
    top_p: Option<Expr>,
    timeout: Option<Expr>,
    reasoning: Option<Expr>,
    tool_choice: Option<Expr>,
    tool_call_concurrency: Option<Expr>,
    max_conversation_messages: Option<Expr>,
    repair_unknown_tools: Option<Expr>,
    cache_instructions: Option<Expr>,
    cache_tool_definitions: Option<Expr>,
}

enum ArgValue {
    Expr(Expr),
    Type(Type),
}

enum ArgItem {
    Flag(Ident),
    KeyValue(Ident, Box<ArgValue>),
}

impl Parse for ArgItem {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let key: Ident = input.parse()?;
        if input.peek(Token![=]) {
            let _: Token![=] = input.parse()?;
            if key == "output" {
                let ty: Type = input.parse()?;
                Ok(Self::KeyValue(key, Box::new(ArgValue::Type(ty))))
            } else {
                let value: Expr = input.parse()?;
                Ok(Self::KeyValue(key, Box::new(ArgValue::Expr(value))))
            }
        } else {
            Ok(Self::Flag(key))
        }
    }
}

impl Parse for AgentArgs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let items = Punctuated::<ArgItem, Token![,]>::parse_terminated(input)?;
        let mut args = Self {
            instructions: None,
            output: None,
            tools: None,
            middleware: None,
            provider: None,
            model: None,
            max_steps: None,
            max_tokens: None,
            temperature: None,
            top_p: None,
            timeout: None,
            reasoning: None,
            tool_choice: None,
            tool_call_concurrency: None,
            max_conversation_messages: None,
            repair_unknown_tools: None,
            cache_instructions: None,
            cache_tool_definitions: None,
        };

        for item in items {
            match item {
                ArgItem::Flag(key) if key == "output" => {
                    return Err(syn::Error::new(
                        key.span(),
                        "`output` requires a type, such as `output = TicketTriage`",
                    ));
                }
                ArgItem::Flag(key) => {
                    let span = key.span();
                    assign_expr_arg(&mut args, key, syn::parse_quote_spanned!(span => true))?;
                }
                ArgItem::KeyValue(key, value) => match *value {
                    ArgValue::Type(ty) if key == "output" => {
                        if args.output.is_some() {
                            return Err(syn::Error::new(key.span(), "duplicate `#[agent]` option `output`"));
                        }
                        args.output = Some(ty);
                    }
                    ArgValue::Expr(expr) => {
                        assign_expr_arg(&mut args, key, expr)?;
                    }
                    ArgValue::Type(_) => {
                        return Err(syn::Error::new(key.span(), "expected an expression"));
                    }
                },
            }
        }

        Ok(args)
    }
}

fn assign_expr_arg(args: &mut AgentArgs, key: Ident, value: Expr) -> syn::Result<()> {
    let name = key.to_string();
    match name.as_str() {
        "tools" => {
            if args.tools.is_some() {
                return Err(syn::Error::new(key.span(), "duplicate `#[agent]` option `tools`"));
            }
            let Expr::Array(array) = value else {
                return Err(syn::Error::new(
                    value.span(),
                    "`tools` expects an array, such as `tools = [lookup_order, tools::web_search()]`",
                ));
            };
            args.tools = Some(array.elems.into_iter().collect());
            return Ok(());
        }
        "middleware" => {
            if args.middleware.is_some() {
                return Err(syn::Error::new(key.span(), "duplicate `#[agent]` option `middleware`"));
            }
            let Expr::Array(array) = value else {
                return Err(syn::Error::new(
                    value.span(),
                    "`middleware` expects an array, such as `middleware = [EnforceTokenBudget::new(50_000)]`",
                ));
            };
            args.middleware = Some(array.elems.into_iter().collect());
            return Ok(());
        }
        _ => {}
    }

    let slot = match name.as_str() {
        "instructions" => &mut args.instructions,
        "provider" => &mut args.provider,
        "model" => &mut args.model,
        "max_steps" => &mut args.max_steps,
        "max_tokens" => &mut args.max_tokens,
        "temperature" => &mut args.temperature,
        "top_p" => &mut args.top_p,
        "timeout" => &mut args.timeout,
        "reasoning" => &mut args.reasoning,
        "tool_choice" => &mut args.tool_choice,
        "tool_call_concurrency" => &mut args.tool_call_concurrency,
        "max_conversation_messages" => &mut args.max_conversation_messages,
        "repair_unknown_tools" => &mut args.repair_unknown_tools,
        "cache_instructions" => &mut args.cache_instructions,
        "cache_tool_definitions" => &mut args.cache_tool_definitions,
        _ => {
            return Err(syn::Error::new(
                key.span(),
                format!(
                    "unknown `#[agent]` option `{name}`; supported options are `instructions`, `output`, `tools`, \
                     `middleware`, `provider`, `model`, `max_steps`, `max_tokens`, `temperature`, `top_p`, \
                     `timeout`, `reasoning`, `tool_choice`, `tool_call_concurrency`, `max_conversation_messages`, \
                     `repair_unknown_tools`, `cache_instructions`, and `cache_tool_definitions`"
                ),
            ));
        }
    };
    if slot.is_some() {
        return Err(syn::Error::new(
            key.span(),
            format!("duplicate `#[agent]` option `{name}`"),
        ));
    }
    *slot = Some(value);
    Ok(())
}

pub(crate) fn expand(args: AgentArgs, item: Item) -> syn::Result<TokenStream> {
    match item {
        Item::Impl(item_impl) => expand_impl(args, item_impl),
        Item::Struct(item_struct) => expand_struct(args, item_struct),
        other => Err(syn::Error::new(
            other.span(),
            "`#[agent]` goes on a `struct` or an `impl Agent for ..` block",
        )),
    }
}

fn expand_struct(args: AgentArgs, item: ItemStruct) -> syn::Result<TokenStream> {
    let Some(instructions) = args.instructions else {
        return Err(syn::Error::new(
            item.ident.span(),
            "`#[agent]` on a struct requires `instructions = \"...\"`; for dynamic instructions, put `#[agent]` on `impl Agent for ..`",
        ));
    };

    let ident = &item.ident;
    let type_name = ident.to_string();
    let (impl_generics, ty_generics, where_clause) = item.generics.split_for_impl();

    let output_ty = args
        .output
        .map_or_else(|| quote! { ::std::string::String }, ToTokens::into_token_stream);

    let option_setters = collect_option_setters(
        args.provider,
        args.model,
        args.max_steps,
        args.max_tokens,
        args.temperature,
        args.top_p,
        args.timeout,
        args.reasoning,
        args.tool_choice,
        args.tool_call_concurrency,
        args.max_conversation_messages,
        args.repair_unknown_tools,
        args.cache_instructions,
        args.cache_tool_definitions,
    );

    let options_method = if option_setters.is_empty() {
        quote! {}
    } else {
        quote! {
            fn options(&self) -> ::laravel::ai::AgentOptions {
                let mut options = ::laravel::ai::AgentOptions::default();
                #(#option_setters)*
                options
            }
        }
    };

    let tools_method = args.tools.map(|items| {
        let chain = expand_tool_list(items);
        quote! {
            fn tools(&self) -> ::laravel::ai::Tools<Self> {
                #chain
            }
        }
    });

    let middleware_method = args.middleware.map(|items| {
        quote! {
            fn middleware(&self) -> ::std::vec::Vec<::laravel::ai::BoxedMiddleware> {
                ::std::vec![#(::laravel::ai::BoxedMiddleware::from(#items)),*]
            }
        }
    });

    Ok(quote! {
        #item

        impl #impl_generics ::laravel::ai::Agent for #ident #ty_generics #where_clause {
            type Output = #output_ty;

            fn instructions(&self) -> ::std::string::String {
                ::std::convert::Into::<::std::string::String>::into(#instructions)
            }

            fn name(&self) -> &'static str {
                #type_name
            }

            #options_method
            #tools_method
            #middleware_method
        }
    })
}

fn expand_impl(args: AgentArgs, mut item: ItemImpl) -> syn::Result<TokenStream> {
    if item.trait_.is_none() {
        return Err(syn::Error::new(
            item.self_ty.span(),
            "`#[agent]` goes on a `struct` or an `impl Agent for ..` block",
        ));
    }

    let has_output = item
        .items
        .iter()
        .any(|member| matches!(member, ImplItem::Type(ty) if ty.ident == "Output"));
    let has_instructions = item
        .items
        .iter()
        .any(|member| matches!(member, ImplItem::Fn(func) if func.sig.ident == "instructions"));
    let has_name = item
        .items
        .iter()
        .any(|member| matches!(member, ImplItem::Fn(func) if func.sig.ident == "name"));
    let has_options = item
        .items
        .iter()
        .any(|member| matches!(member, ImplItem::Fn(func) if func.sig.ident == "options"));
    let has_tools = item
        .items
        .iter()
        .any(|member| matches!(member, ImplItem::Fn(func) if func.sig.ident == "tools"));
    let has_middleware = item
        .items
        .iter()
        .any(|member| matches!(member, ImplItem::Fn(func) if func.sig.ident == "middleware"));

    if let Some(output_ty) = args.output {
        if has_output {
            return Err(syn::Error::new(
                output_ty.span(),
                "define `Output` either in `#[agent(output = ..)]` or in the `impl` block, not both",
            ));
        }
        item.items.insert(
            0,
            syn::parse_quote! {
                type Output = #output_ty;
            },
        );
    } else if !has_output {
        item.items.insert(
            0,
            syn::parse_quote! {
                type Output = ::std::string::String;
            },
        );
    }

    if let Some(instructions) = args.instructions {
        if has_instructions {
            return Err(syn::Error::new(
                instructions.span(),
                "define instructions either in `#[agent(instructions = ..)]` or in `fn instructions(&self)`, not both",
            ));
        }
        item.items.push(syn::parse_quote! {
            fn instructions(&self) -> ::std::string::String {
                ::std::convert::Into::<::std::string::String>::into(#instructions)
            }
        });
    }

    if !has_name {
        let type_name = short_type_name(&item.self_ty);
        item.items.push(syn::parse_quote! {
            fn name(&self) -> &'static str {
                #type_name
            }
        });
    }

    let option_setters = collect_option_setters(
        args.provider,
        args.model,
        args.max_steps,
        args.max_tokens,
        args.temperature,
        args.top_p,
        args.timeout,
        args.reasoning,
        args.tool_choice,
        args.tool_call_concurrency,
        args.max_conversation_messages,
        args.repair_unknown_tools,
        args.cache_instructions,
        args.cache_tool_definitions,
    );

    if !option_setters.is_empty() {
        if has_options {
            return Err(syn::Error::new(
                item.self_ty.span(),
                "define options either in `#[agent(..)]` or in `fn options(&self)`, not both",
            ));
        }

        item.items.push(syn::parse_quote! {
            fn options(&self) -> ::laravel::ai::AgentOptions {
                let mut options = ::laravel::ai::AgentOptions::default();
                #(#option_setters)*
                options
            }
        });
    }

    if let Some(tools) = args.tools {
        if has_tools {
            return Err(syn::Error::new(
                item.self_ty.span(),
                "define tools either in `#[agent(tools = [..])]` or in `fn tools(&self)`, not both",
            ));
        }
        let chain = expand_tool_list(tools);
        item.items.push(syn::parse_quote! {
            fn tools(&self) -> ::laravel::ai::Tools<Self> {
                #chain
            }
        });
    }

    if let Some(middleware) = args.middleware {
        if has_middleware {
            return Err(syn::Error::new(
                item.self_ty.span(),
                "define middleware either in `#[agent(middleware = [..])]` or in `fn middleware(&self)`, not both",
            ));
        }
        item.items.push(syn::parse_quote! {
            fn middleware(&self) -> ::std::vec::Vec<::laravel::ai::BoxedMiddleware> {
                ::std::vec![#(::laravel::ai::BoxedMiddleware::from(#middleware)),*]
            }
        });
    }

    Ok(item.to_token_stream())
}

#[expect(
    clippy::too_many_arguments,
    reason = "maps each `#[agent]` option directly onto an AgentOptions setter"
)]
fn collect_option_setters(
    provider: Option<Expr>,
    model: Option<Expr>,
    max_steps: Option<Expr>,
    max_tokens: Option<Expr>,
    temperature: Option<Expr>,
    top_p: Option<Expr>,
    timeout: Option<Expr>,
    reasoning: Option<Expr>,
    tool_choice: Option<Expr>,
    tool_call_concurrency: Option<Expr>,
    max_conversation_messages: Option<Expr>,
    repair_unknown_tools: Option<Expr>,
    cache_instructions: Option<Expr>,
    cache_tool_definitions: Option<Expr>,
) -> Vec<TokenStream> {
    let mut option_setters = Vec::new();
    if let Some(provider) = provider {
        option_setters.push(quote! { options = options.provider(#provider); });
    }
    if let Some(model) = model {
        option_setters.push(quote! { options = options.model(#model); });
    }
    if let Some(max_steps) = max_steps {
        option_setters.push(quote! { options = options.max_steps(#max_steps); });
    }
    if let Some(max_tokens) = max_tokens {
        option_setters.push(quote! { options = options.max_tokens(#max_tokens); });
    }
    if let Some(temperature) = temperature {
        option_setters.push(quote! { options = options.temperature(#temperature); });
    }
    if let Some(top_p) = top_p {
        option_setters.push(quote! { options = options.top_p(#top_p); });
    }
    if let Some(timeout) = timeout {
        option_setters.push(quote! { options = options.timeout(#timeout); });
    }
    if let Some(reasoning) = reasoning {
        option_setters.push(quote! { options = options.reasoning(#reasoning); });
    }
    if let Some(tool_choice) = tool_choice {
        option_setters.push(quote! { options = options.tool_choice(#tool_choice); });
    }
    if let Some(concurrency) = tool_call_concurrency {
        option_setters.push(quote! { options = options.tool_call_concurrency(#concurrency); });
    }
    if let Some(limit) = max_conversation_messages {
        option_setters.push(quote! { options = options.max_conversation_messages(#limit); });
    }
    if let Some(repair) = repair_unknown_tools {
        option_setters.push(quote! { options = options.repair_unknown_tools(#repair); });
    }
    if let Some(cache) = cache_instructions {
        option_setters.push(quote! { options = options.cache_instructions(#cache); });
    }
    if let Some(cache) = cache_tool_definitions {
        option_setters.push(quote! { options = options.cache_tool_definitions(#cache); });
    }
    option_setters
}

fn short_type_name(ty: &syn::Type) -> String {
    if let syn::Type::Path(path) = ty
        && let Some(segment) = path.path.segments.last()
    {
        return segment.ident.to_string();
    }
    ty.to_token_stream().to_string()
}
