use regex::{Captures, Regex};
use std::sync::Arc;

use super::{Content, Node, Root};
use crate::helpers::regexp::{Pattern, Scan};

#[derive(Clone, Copy)]
pub enum Find<'a> {
  Regex(&'a Regex),
  Pattern(Pattern),
}

impl<'a> From<&'a Regex> for Find<'a> {
  fn from(value: &'a Regex) -> Self {
    Self::Regex(value)
  }
}

impl From<Pattern> for Find<'_> {
  fn from(value: Pattern) -> Self {
    Self::Pattern(value)
  }
}

pub enum Replacement<T = Node> {
  Reject,
  Remove,
  Text(String),
  Node(T),
  Many(Vec<T>),
}

type Replacer<'a> = dyn FnMut(&Captures<'_>, &mut Vec<Node>, usize) -> Replacement + 'a;

pub struct Rule<'a> {
  find: Find<'a>,
  global: bool,
  replace: Box<Replacer<'a>>,
}

impl<'a> Rule<'a> {
  pub fn new(
    find: impl Into<Find<'a>>,
    mut replace: impl FnMut(&Captures<'_>) -> Replacement + 'a,
  ) -> Self {
    Self::with_context(find, move |caps, _, _| replace(caps))
  }

  pub fn with_context(
    find: impl Into<Find<'a>>,
    replace: impl FnMut(&Captures<'_>, &mut Vec<Node>, usize) -> Replacement + 'a,
  ) -> Self {
    Self {
      find: find.into(),
      global: true,
      replace: Box::new(replace),
    }
  }

  pub fn first(mut self) -> Self {
    self.global = false;
    self
  }
}

pub(in crate::content) fn replace_value<T>(
  input: &str,
  find: Find<'_>,
  global: bool,
  mut replace: impl FnMut(&Captures<'_>) -> Replacement<T>,
  text: impl Fn(&str) -> T,
) -> Option<Vec<T>> {
  let mut output = Vec::new();
  let mut start = 0;
  let mut search = 0;
  let mut scan = Scan::new(input);
  let mut changed = false;
  loop {
    let captures = match find {
      Find::Regex(re) => re.captures_at(input, search),
      Find::Pattern(pattern) => scan.captures_at(pattern, search),
    };
    let Some(captures) = captures else { break };
    let matched = captures.get(0).expect("complete match");
    let replacement = replace(&captures);
    let rejected = matches!(replacement, Replacement::Reject);
    if !rejected {
      changed = true;
      if start < matched.start() {
        output.push(text(&input[start..matched.start()]));
      }
      match replacement {
        Replacement::Text(value) if !value.is_empty() => output.push(text(&value)),
        Replacement::Node(node) => output.push(node),
        Replacement::Many(nodes) => output.extend(nodes),
        _ => {}
      }
      start = matched.end();
    }
    if !global {
      break;
    }
    // A rejection permits an overlapping match. Always advance one complete
    // scalar on a rejection or an empty match to avoid an infinite loop.
    search = if rejected || matched.is_empty() {
      let Some(next) = input[matched.start()..].chars().next() else {
        break;
      };
      matched.start() + next.len_utf8()
    } else {
      matched.end()
    };
  }
  if !changed {
    return None;
  }
  if start < input.len() {
    output.push(text(&input[start..]));
  }
  Some(output)
}

pub(in crate::content) fn visit(nodes: &mut Vec<Node>, rule: &mut Rule<'_>) {
  let mut index = 0;
  while let Some(node) = nodes.get(index) {
    let replacement = if let Content::Text(value) = &node.content {
      // A context-aware callback may replace siblings or attach children.
      let input = value.value.clone();
      replace_value(
        &input,
        rule.find,
        rule.global,
        |c| (rule.replace)(c, nodes, index),
        |v| Node::text(v),
      )
      .map(|replacement| (replacement, input))
    } else {
      None
    };
    let Some(current) = nodes.get_mut(index) else {
      break;
    };
    if !current.children.is_empty() {
      visit(&mut current.children, rule);
    }
    if let Some((replacement, input)) = replacement {
      // NAST locates the replaced text by reference, not by value. Most
      // matches have only two owners (the current node and this callback).
      if Arc::strong_count(&input) > 2
        && let Some(first) = nodes[..index].iter().position(
          |earlier| matches!(&earlier.content, Content::Text(t) if Arc::ptr_eq(&input, &t.value)),
        )
      {
        index = first;
      }
      let len = replacement.len();
      nodes.splice(index..=index, replacement);
      index += len;
    } else {
      index += 1;
    }
  }
}

pub fn find_and_replace(tree: &mut Root, rules: &mut [Rule<'_>]) {
  for rule in rules {
    visit(&mut tree.children, rule);
  }
}
