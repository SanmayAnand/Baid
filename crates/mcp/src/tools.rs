//! The MCP tools, `recall`, `remember` and the read-only `why` (ADR-020), each mapped onto
//! one call of BAiD's HTTP API. There is no undo tool: undo is an operator's, on the admin
//! listener.
//!
//! Tool descriptions are product copy: the model decides when to call a tool from its
//! description alone.

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock};
use rmcp::{schemars, tool, tool_handler, tool_router, ErrorData};
use serde::Deserialize;

use crate::client::{CallError, Client, Fact};
use crate::text;

/// Arguments of `recall`.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RecallArgs {
    /// What you want to know, in plain language.
    pub query: String,
    /// Only memories about these entities (ids such as a customer, ticket or file). After a
    /// remember note or refusal, recall exactly the entities it names.
    #[serde(default)]
    pub entities: Option<Vec<String>>,
    /// The most tokens of memory to return, 64 to 32000. Default 2000.
    #[serde(default)]
    pub token_budget: Option<u32>,
}

/// Arguments of `remember`.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RememberArgs {
    /// The fact, in one or a few plain sentences that make sense on their own later.
    pub fact: String,
    /// The entities the fact is about (ids such as a customer, ticket or file). Name them:
    /// they are how a teammate's change to the same thing is caught.
    #[serde(default)]
    pub entities: Option<Vec<String>>,
    /// Entities the fact relied on without being about them, such as the policy a decision
    /// follows. Optional.
    #[serde(default)]
    pub based_on: Option<Vec<String>>,
}

/// Arguments of `why`.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WhyArgs {
    /// The entity to explain (an id such as a customer, ticket or file).
    pub entity: String,
    /// The most writes to list, 1 to 200. Default 20.
    #[serde(default)]
    pub limit: Option<u32>,
}

/// The tool server for one MCP client: one BAiD session.
#[derive(Debug, Clone)]
pub struct Tools {
    client: Client,
}

impl Tools {
    /// Tools that call BAiD as `client`'s session.
    pub fn new(client: Client) -> Self {
        Tools { client }
    }
}

#[tool_router]
impl Tools {
    #[tool(
        description = "Look up what you and your teammates already know about a topic, \
                       before you answer or act on it. Also use it to re-read what a \
                       remember result says changed.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn recall(
        &self,
        Parameters(a): Parameters<RecallArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        let entities = a.entities.unwrap_or_default();
        Ok(
            match self
                .client
                .recall(&a.query, &entities, a.token_budget)
                .await
            {
                Ok(r) => success(text::recalled(&r)),
                Err(e) => error(text::failed("recall", &e)),
            },
        )
    }

    #[tool(
        description = "Save a durable fact you learned, so later steps, later sessions and \
                       teammates can use it. Name the entities it is about. If the result \
                       says the fact was not saved, or that something changed, recall what \
                       it names before going on.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            open_world_hint = false
        )
    )]
    async fn remember(
        &self,
        Parameters(a): Parameters<RememberArgs>,
    ) -> Result<CallToolResult, ErrorData> {
        let fact = Fact {
            text: a.fact,
            entities: a.entities.unwrap_or_default(),
            based_on: a.based_on.unwrap_or_default(),
        };
        let named_none = fact.entities.is_empty();
        Ok(match self.client.remember(&fact).await {
            Ok(r) => success(text::remembered(&r, named_none)),
            Err(CallError::Api(e)) if e.code == "stale_write" => error(text::refused(&e)),
            Err(e) => error(text::failed("save this", &e)),
        })
    }

    #[tool(
        description = "See who wrote an entity recently and what each writer had seen of it, \
                       newest first. Use it when a result says a teammate changed something, \
                       to find out who did and whether a write missed an earlier one; recall \
                       the entity for what it now says.",
        annotations(read_only_hint = true, open_world_hint = false)
    )]
    async fn why(&self, Parameters(a): Parameters<WhyArgs>) -> Result<CallToolResult, ErrorData> {
        Ok(match self.client.why(&a.entity, a.limit).await {
            Ok(h) => success(text::history(&h, self.client.session())),
            Err(e) => error(text::failed("look up the history", &e)),
        })
    }
}

#[tool_handler(
    name = "baid",
    instructions = "BAiD is the shared memory of the agents working with you. Recall before \
                    acting on something a teammate may have changed; remember durable facts, \
                    naming the entities they are about. When a result says something changed \
                    since you last read it, recall it before relying on it."
)]
impl rmcp::ServerHandler for Tools {}

fn success(s: String) -> CallToolResult {
    CallToolResult::success(vec![ContentBlock::text(s)])
}

fn error(s: String) -> CallToolResult {
    CallToolResult::error(vec![ContentBlock::text(s)])
}
