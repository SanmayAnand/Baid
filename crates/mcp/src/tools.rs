//! The MCP tools, `recall`, `remember` and the read-only `why` (ADR-020), each mapped onto
//! one call of BAiD's HTTP API. There is no undo tool: undo is an operator's, on the admin
//! listener.
//!
//! Tool descriptions are product copy: the model decides when to call a tool from its
//! description alone.

use std::time::Duration;

use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock};
use rmcp::service::RequestContext;
use rmcp::{schemars, tool, tool_handler, tool_router, ErrorData, RoleServer};
use serde::Deserialize;

use crate::client::{CallError, Client, Fact, LocalApi};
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

/// Who is calling over `/mcp`: the request's own `Authorization` header, already checked,
/// and its BAiD session. The server puts it in the HTTP request's extensions.
#[derive(Debug, Clone)]
pub struct Caller {
    pub authorization: String,
    pub session: String,
}

/// The tool server: for stdio one BAiD session, for `/mcp` the session and key of each
/// request.
#[derive(Clone)]
pub struct Tools {
    source: Source,
}

#[derive(Clone)]
enum Source {
    Fixed(Client),
    PerRequest { api: LocalApi, timeout: Duration },
}

impl std::fmt::Debug for Tools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.source {
            Source::Fixed(c) => f.debug_tuple("Tools").field(c).finish(),
            Source::PerRequest { .. } => f.write_str("Tools(per request)"),
        }
    }
}

impl Tools {
    /// Tools that call BAiD as `client`'s session.
    pub fn new(client: Client) -> Self {
        Tools {
            source: Source::Fixed(client),
        }
    }

    /// Tools that call `api` in process as each request's [`Caller`].
    pub fn per_request(api: LocalApi, timeout: Duration) -> Self {
        Tools {
            source: Source::PerRequest { api, timeout },
        }
    }

    /// The client for this call.
    fn client(&self, ctx: &RequestContext<RoleServer>) -> Result<Client, CallToolResult> {
        match &self.source {
            Source::Fixed(c) => Ok(c.clone()),
            Source::PerRequest { api, timeout } => ctx
                .extensions
                .get::<http::request::Parts>()
                .and_then(|p| p.extensions.get::<Caller>())
                .map(|c| Client::local(api.clone(), &c.authorization, &c.session, *timeout))
                // The server sets the caller on every request it lets through.
                .ok_or_else(|| error("BAiD could not tell who is calling.".to_owned())),
        }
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
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = match self.client(&ctx) {
            Ok(c) => c,
            Err(e) => return Ok(e),
        };
        let entities = a.entities.unwrap_or_default();
        Ok(
            match client.recall(&a.query, &entities, a.token_budget).await {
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
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = match self.client(&ctx) {
            Ok(c) => c,
            Err(e) => return Ok(e),
        };
        let fact = Fact {
            text: a.fact,
            entities: a.entities.unwrap_or_default(),
            based_on: a.based_on.unwrap_or_default(),
        };
        let named_none = fact.entities.is_empty();
        Ok(match client.remember(&fact).await {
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
    async fn why(
        &self,
        Parameters(a): Parameters<WhyArgs>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let client = match self.client(&ctx) {
            Ok(c) => c,
            Err(e) => return Ok(e),
        };
        Ok(match client.why(&a.entity, a.limit).await {
            Ok(h) => success(text::history(&h, client.session())),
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
