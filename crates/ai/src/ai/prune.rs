//! Message history pruning for long multi-step loops, preserving tool call/result and approval
//! pair invariants.

use std::collections::{HashMap, HashSet};

use super::message::{ContentPart, Message, Role};

/// Which parts to retain when pruning reasoning blocks or tool calls from message history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    /// Keep everything (no pruning).
    All,
    /// Remove all matching parts.
    None,
    /// Remove matching parts from every message before the last `n` messages.
    LastMessages(usize),
}

/// Configuration for [`prune_messages`].
///
/// ```
/// use laravel::ai::{Keep, Prune, prune_messages};
///
/// let config = Prune::new()
///     .reasoning(Keep::LastMessages(1))
///     .tool_calls(Keep::LastMessages(4));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prune {
    reasoning: Keep,
    tool_calls: Keep,
    only_tools: Option<HashSet<String>>,
    remove_empty_messages: bool,
}

impl Default for Prune {
    fn default() -> Self {
        Self::new()
    }
}

impl Prune {
    /// Start a pruning configuration that keeps everything until configured.
    #[must_use]
    pub fn new() -> Self {
        Self {
            reasoning: Keep::All,
            tool_calls: Keep::All,
            only_tools: None,
            remove_empty_messages: true,
        }
    }

    /// Control which reasoning parts to keep.
    #[must_use]
    pub fn reasoning(mut self, keep: Keep) -> Self {
        self.reasoning = keep;
        self
    }

    /// Control which tool call, tool result, and tool approval parts to keep.
    #[must_use]
    pub fn tool_calls(mut self, keep: Keep) -> Self {
        self.tool_calls = keep;
        self
    }

    /// Limit tool pruning to only the named tools, leaving other tools untouched.
    #[must_use]
    pub fn only_tools<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.only_tools = Some(names.into_iter().map(Into::into).collect());
        self
    }

    /// Whether to keep messages whose content becomes empty after pruning. Defaults to removing them.
    #[must_use]
    pub fn keep_empty_messages(mut self, keep: bool) -> Self {
        self.remove_empty_messages = !keep;
        self
    }
}

/// Prune reasoning blocks and tool calls/results from `messages` according to `config`.
///
/// Tool call/result pairs and approval request/response pairs that appear inside the retained tail
/// are kept together across earlier messages so providers never receive orphaned tool results.
#[must_use]
pub fn prune_messages(messages: &[Message], config: &Prune) -> Vec<Message> {
    let mut out = messages.to_vec();
    let total = out.len();

    // Step 1: prune reasoning parts from assistant messages outside the retained tail...
    if config.reasoning != Keep::All {
        let keep_from = keep_start_index(total, config.reasoning);
        for (index, message) in out.iter_mut().enumerate() {
            if message.role == Role::Assistant && index < keep_from {
                message
                    .content
                    .retain(|part| !matches!(part, ContentPart::Reasoning { .. }));
                message.replay_blocks.clear();
            }
        }
    }

    // Step 2: prune tool calls, tool results, and approvals while keeping retained pairs intact...
    if config.tool_calls != Keep::All {
        let keep_from = keep_start_index(total, config.tool_calls);

        // Map tool_call_id -> tool_name globally so approval responses can be matched by tool name...
        let mut call_to_tool: HashMap<String, String> = HashMap::new();
        for message in &out {
            for part in &message.content {
                match part {
                    ContentPart::ToolCall(call) => {
                        call_to_tool.insert(call.id.clone(), call.name.clone());
                    }
                    ContentPart::ToolResult(result) => {
                        call_to_tool.insert(result.id.clone(), result.name.clone());
                    }
                    ContentPart::ToolApprovalRequest {
                        tool_call_id,
                        tool_name,
                        ..
                    } => {
                        call_to_tool.insert(tool_call_id.clone(), tool_name.clone());
                    }
                    _ => {}
                }
            }
        }

        // Any tool call referenced inside the kept tail must keep its matching call/result/approval...
        let mut kept_ids: HashSet<String> = HashSet::new();
        for message in out.iter().skip(keep_from) {
            for part in &message.content {
                match part {
                    ContentPart::ToolCall(call) => {
                        kept_ids.insert(call.id.clone());
                    }
                    ContentPart::ToolResult(result) => {
                        kept_ids.insert(result.id.clone());
                    }
                    ContentPart::ToolApprovalRequest { tool_call_id, .. }
                    | ContentPart::ToolApprovalResponse { tool_call_id, .. } => {
                        kept_ids.insert(tool_call_id.clone());
                    }
                    _ => {}
                }
            }
        }

        for (index, message) in out.iter_mut().enumerate() {
            if index >= keep_from || !matches!(message.role, Role::Assistant | Role::Tool) {
                continue;
            }
            message.content.retain(|part| {
                let id = match part {
                    ContentPart::ToolCall(call) => Some(call.id.as_str()),
                    ContentPart::ToolResult(result) => Some(result.id.as_str()),
                    ContentPart::ToolApprovalRequest { tool_call_id, .. }
                    | ContentPart::ToolApprovalResponse { tool_call_id, .. } => Some(tool_call_id.as_str()),
                    _ => None,
                };
                let Some(id) = id else {
                    return true;
                };
                if kept_ids.contains(id) {
                    return true;
                }
                if let Some(only) = &config.only_tools {
                    return call_to_tool.get(id).is_none_or(|name| !only.contains(name));
                }
                false
            });
        }
    }

    if config.remove_empty_messages {
        out.retain(|message| !message.content.is_empty());
    }

    out
}

fn keep_start_index(total: usize, keep: Keep) -> usize {
    match keep {
        Keep::All => 0,
        Keep::None => total,
        Keep::LastMessages(n) => total.saturating_sub(n),
    }
}
