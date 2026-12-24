//! Syntax checks shared by the library, tests and standalone Rust targets.

use proc_macro2::{Span, TokenStream, TokenTree};
use syn::parse::Parser;
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{Attribute, Meta, Token};

mod comments;

pub(super) struct Finding {
  pub line: usize,
  pub rule: &'static str,
  pub message: &'static str,
  pub library_only: bool,
}

pub(super) fn inspect(file: &syn::File, source: &str) -> Vec<Finding> {
  let mut detector = Detector {
    findings: Vec::new(),
    in_test: test_only(&file.attrs),
  };
  detector.visit_file(file);
  comments::inspect(source, &mut detector.findings);
  detector.findings
}

pub(super) fn test_only(attrs: &[Attribute]) -> bool {
  attrs.iter().any(|attr| {
    let path = attr.path();
    if path.segments.last().is_some_and(|segment| {
      matches!(
        segment.ident.to_string().as_str(),
        "test" | "rstest" | "wasm_bindgen_test"
      )
    }) {
      return true;
    }
    if path.is_ident("cfg") {
      return attr
        .parse_args::<Meta>()
        .is_ok_and(|meta| requires_test(&meta));
    }
    false
  })
}

fn meta_args(list: &syn::MetaList) -> Punctuated<Meta, Token![,]> {
  Punctuated::<Meta, Token![,]>::parse_terminated
    .parse2(list.tokens.clone())
    .unwrap_or_default()
}

fn requires_test(meta: &Meta) -> bool {
  match meta {
    Meta::Path(path) => path.is_ident("test"),
    Meta::List(list) if list.path.is_ident("all") => meta_args(list).iter().any(requires_test),
    Meta::List(list) if list.path.is_ident("any") => {
      let args = meta_args(list);
      !args.is_empty() && args.iter().all(requires_test)
    }
    _ => false,
  }
}

fn broad_allow(meta: &Meta) -> bool {
  let Meta::List(list) = meta else {
    return false;
  };
  if list.path.is_ident("cfg_attr") {
    return meta_args(list).iter().skip(1).any(broad_allow);
  }
  list.path.is_ident("allow")
    && meta_args(list).iter().any(|arg| {
      let path = arg.path();
      path.is_ident("warnings")
        || path.is_ident("unused")
        || (path.segments.len() == 2
          && path.segments[0].ident == "clippy"
          && path.segments[1].ident == "all")
    })
}

struct Detector {
  findings: Vec<Finding>,
  in_test: bool,
}

impl Detector {
  fn finding(&mut self, span: Span, rule: &'static str, message: &'static str, library_only: bool) {
    if !library_only || !self.in_test {
      self.findings.push(Finding {
        line: span.start().line,
        rule,
        message,
        library_only,
      });
    }
  }

  fn with_scope(&mut self, attrs: &[Attribute], visit: impl FnOnce(&mut Self)) {
    let previous = self.in_test;
    self.in_test |= test_only(attrs);
    visit(self);
    self.in_test = previous;
  }

  fn macro_name(&mut self, ident: &syn::Ident) {
    let (rule, message, library_only) = match ident.to_string().as_str() {
      "todo" | "unimplemented" => ("unfinished", "unfinished implementation macro", false),
      "dbg" => ("debug-macro", "debug macro left in code", false),
      "print" | "println" | "eprint" | "eprintln" => (
        "console-print",
        "direct console output in library code",
        true,
      ),
      "panic" => ("panic", "explicit panic in library code", true),
      _ => return,
    };
    self.finding(ident.span(), rule, message, library_only);
  }

  fn method_name(&mut self, ident: &syn::Ident) {
    if ident == "unwrap" || ident == "unwrap_err" {
      self.finding(
        ident.span(),
        "unwrap",
        "unchecked unwrap in library code",
        true,
      );
    }
  }

  fn attribute_meta(&mut self, meta: &Meta) {
    if broad_allow(meta) {
      self.finding(
        meta.path().segments[0].ident.span(),
        "broad-allow",
        "broad lint suppression",
        false,
      );
    }
  }

  // Macro inputs are token streams, so visit nested invocations and calls without
  // interpreting strings as code or assuming every macro takes Rust expressions.
  fn macro_tokens(&mut self, tokens: TokenStream) {
    // Macros may wrap complete Rust items with their own test attributes.
    // Other inputs (notably tokio::select! arms) need the token fallback.
    if tokens
      .clone()
      .into_iter()
      .any(|token| matches!(token, TokenTree::Punct(p) if p.as_char() == '#'))
      && let Ok(file) = syn::parse2::<syn::File>(tokens.clone())
    {
      self.with_scope(&file.attrs, |detector| detector.visit_file(&file));
      return;
    }
    let tokens: Vec<_> = tokens.into_iter().collect();
    for (index, token) in tokens.iter().enumerate() {
      match token {
        TokenTree::Group(group) => {
          let follows_hash =
            index > 0 && matches!(&tokens[index - 1], TokenTree::Punct(p) if p.as_char() == '#');
          let follows_inner_hash = index > 1
            && matches!(&tokens[index - 1], TokenTree::Punct(p) if p.as_char() == '!')
            && matches!(&tokens[index - 2], TokenTree::Punct(p) if p.as_char() == '#');
          if group.delimiter() == proc_macro2::Delimiter::Bracket
            && (follows_hash || follows_inner_hash)
            && let Ok(meta) = syn::parse2::<Meta>(group.stream())
          {
            self.attribute_meta(&meta);
          }
          self.macro_tokens(group.stream());
        }
        TokenTree::Ident(ident) => {
          if matches!(tokens.get(index + 1), Some(TokenTree::Punct(p)) if p.as_char() == '!')
            && matches!(tokens.get(index + 2), Some(TokenTree::Group(_)))
          {
            self.macro_name(ident);
          }
          if index > 0
            && matches!(tokens.get(index - 1), Some(TokenTree::Punct(p)) if p.as_char() == '.')
            && matches!(tokens.get(index + 1), Some(TokenTree::Group(group)) if group.delimiter() == proc_macro2::Delimiter::Parenthesis && group.stream().is_empty())
          {
            self.method_name(ident);
          }
        }
        _ => {}
      }
    }
  }
}

macro_rules! scoped_visit {
  ($method:ident, $node:ty) => {
    fn $method(&mut self, node: &'ast $node) {
      self.with_scope(&node.attrs, |detector| visit::$method(detector, node));
    }
  };
}

impl<'ast> Visit<'ast> for Detector {
  scoped_visit!(visit_item_mod, syn::ItemMod);
  scoped_visit!(visit_item_fn, syn::ItemFn);
  scoped_visit!(visit_item_impl, syn::ItemImpl);
  scoped_visit!(visit_item_trait, syn::ItemTrait);
  scoped_visit!(visit_item_const, syn::ItemConst);
  scoped_visit!(visit_item_static, syn::ItemStatic);
  scoped_visit!(visit_item_macro, syn::ItemMacro);
  scoped_visit!(visit_impl_item_fn, syn::ImplItemFn);
  scoped_visit!(visit_impl_item_const, syn::ImplItemConst);
  scoped_visit!(visit_impl_item_macro, syn::ImplItemMacro);
  scoped_visit!(visit_trait_item_fn, syn::TraitItemFn);
  scoped_visit!(visit_trait_item_const, syn::TraitItemConst);
  scoped_visit!(visit_trait_item_macro, syn::TraitItemMacro);
  scoped_visit!(visit_expr_async, syn::ExprAsync);
  scoped_visit!(visit_expr_block, syn::ExprBlock);
  scoped_visit!(visit_expr_call, syn::ExprCall);
  scoped_visit!(visit_expr_closure, syn::ExprClosure);
  scoped_visit!(visit_expr_const, syn::ExprConst);
  scoped_visit!(visit_expr_for_loop, syn::ExprForLoop);
  scoped_visit!(visit_expr_if, syn::ExprIf);
  scoped_visit!(visit_expr_loop, syn::ExprLoop);
  scoped_visit!(visit_expr_macro, syn::ExprMacro);
  scoped_visit!(visit_expr_match, syn::ExprMatch);
  scoped_visit!(visit_expr_unsafe, syn::ExprUnsafe);
  scoped_visit!(visit_expr_while, syn::ExprWhile);
  scoped_visit!(visit_arm, syn::Arm);
  scoped_visit!(visit_local, syn::Local);
  scoped_visit!(visit_stmt_macro, syn::StmtMacro);

  fn visit_attribute(&mut self, node: &'ast Attribute) {
    self.attribute_meta(&node.meta);
    visit::visit_attribute(self, node);
  }

  fn visit_macro(&mut self, node: &'ast syn::Macro) {
    if let Some(segment) = node.path.segments.last() {
      self.macro_name(&segment.ident);
    }
    self.macro_tokens(node.tokens.clone());
  }

  fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
    self.with_scope(&node.attrs, |detector| {
      if node.args.is_empty() {
        detector.method_name(&node.method);
      }
      visit::visit_expr_method_call(detector, node);
    });
  }
}

#[cfg(test)]
mod tests;
