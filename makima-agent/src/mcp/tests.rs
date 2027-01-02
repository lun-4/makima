use super::tool_search::{
    MAX_SEARCH_LOADS, SEARCH_HEADER_MODEL, SEARCH_NO_MATCH, SEARCH_OVERFLOW_PREFIX,
};
use super::*;
use crate::test_util::HANG_GUARD;
use async_lock::{Barrier, Mutex as AsyncMutex};
use config::{RawServerConfig, RawStdioFields, RawTransport};
use makima_config::GatedFile;
use makima_config::locations::PROJECT_DIR;
use makima_providers::Role;
use std::sync::atomic::{AtomicUsize, Ordering};
use test_case::test_case;

const BROKEN_MCP_TOML: &str = "[mcp.srv\n";
const BLOCKED_TOOL: &str = "srv.get";

const DEFAULT_TIMEOUT_MS: u64 = 30_000;

#[test]
fn prompt_binding_rejects_replacement_before_transport_call() {
    let session = test_support::stub_session(&[]);
    let identity = Arc::new(());
    let transport: Arc<dyn McpTransport> = FakeTransport::new();
    let prompt = || PromptRef {
        raw_name: "example".into(),
        transport: Arc::clone(&transport),
        identity: Arc::clone(&identity),
    };
    let mut first = McpPublishedState::default();
    first.index.prompts.insert("stub.example".into(), prompt());
    session.handle.published.store(Arc::new(first));
    let binding = session.prompt_binding("stub.example").unwrap();
    let mut replacement = McpPublishedState::default();
    replacement.index.prompts.insert(
        "stub.example".into(),
        PromptRef {
            raw_name: "example".into(),
            transport,
            identity: Arc::new(()),
        },
    );
    session.handle.published.store(Arc::new(replacement));
    assert!(!session.prompt_is_current(&binding));
    let result = smol::block_on(session.get_bound_prompt(&binding, &HashMap::new()));
    assert!(matches!(result, Err(McpError::UnknownPrompt { .. })));
}

#[test]
fn bound_search_survives_unrelated_publication_change() {
    let session = test_support::stub_session(&[("stub.pinned", "pinned capability")]);
    let published = session.published_binding();
    let pinned = published.state.index.tools.get("stub.pinned").unwrap();
    let mut replacement = McpPublishedState::default();
    replacement.index.tools.insert(
        Arc::from("stub.pinned"),
        ToolRef {
            raw_name: pinned.raw_name.clone(),
            transport: Arc::clone(&pinned.transport),
        },
    );
    replacement.index.tools.insert(
        Arc::from("other.unrelated"),
        ToolRef {
            raw_name: "unrelated".into(),
            transport: Arc::clone(&pinned.transport),
        },
    );
    replacement.index.descriptors = Arc::from([
        ToolDescriptor {
            qualified_name: Arc::from("stub.pinned"),
            always_load: false,
            definition: json!({"name": "stub__pinned", "description": "pinned capability"}),
        },
        ToolDescriptor {
            qualified_name: Arc::from("other.unrelated"),
            always_load: false,
            definition: json!({"name": "other__unrelated", "description": "unrelated"}),
        },
    ]);
    session.handle.published.store(Arc::new(replacement));

    assert!(session.published_is_current(&published));
    let result = session
        .search_bound_tools(&published, &ToolFilter::All, "pinned", CallOrigin::Model)
        .unwrap();
    assert!(result.contains("stub__pinned"), "got: {result}");
    assert!(!result.contains("other__unrelated"), "got: {result}");

    let mut replaced = McpPublishedState::default();
    replaced.index.tools.insert(
        Arc::from("stub.pinned"),
        ToolRef {
            raw_name: "pinned".into(),
            transport: FakeTransport::new(),
        },
    );
    replaced.index.descriptors = Arc::from([ToolDescriptor {
        qualified_name: Arc::from("stub.pinned"),
        always_load: false,
        definition: json!({"name": "stub__pinned", "description": "pinned capability"}),
    }]);
    session.handle.published.store(Arc::new(replaced));
    let result = session
        .search_bound_tools(&published, &ToolFilter::All, "pinned", CallOrigin::Model)
        .unwrap();
    assert!(result.contains(SEARCH_NO_MATCH), "got: {result}");
}

#[test]
fn tool_binding_survives_unrelated_server_publication() {
    smol::block_on(async {
        let transport = FakeTransport::new();
        let (mut inner, session) = setup(vec![fake_entry("pinned", transport.clone())]);
        let published = session.published_binding();
        let binding = session
            .tool_bindings(&published)
            .into_iter()
            .find(|binding| binding.qualified_name().as_ref() == "pinned.tool")
            .unwrap();

        inner
            .entries
            .push(fake_entry("unrelated", FakeTransport::new()));
        inner.generation += 1;
        publish(&inner, &session.handle.published);

        assert!(session.binding_is_current(&binding));
        assert_eq!(
            session.call_bound_tool(&binding, &json!({})).await.unwrap(),
            "ok"
        );
    });
}

#[test_case(false ; "removed")]
#[test_case(true ; "replaced")]
fn published_binding_does_not_rebind(replace: bool) {
    let session = test_support::stub_session(&[("stub.pinned", "original")]);
    let published = session.published_binding();
    let binding = session.tool_bindings(&published).pop().unwrap();
    assert!(session.binding_is_current(&binding));
    assert!(session.published_is_current(&published));
    let replacement = if replace {
        test_support::stub_session(&[("stub.pinned", "replacement")])
    } else {
        test_support::stub_session(&[])
    };
    session
        .handle
        .published
        .store(replacement.handle.published.load_full());
    assert!(!session.binding_is_current(&binding));
    assert!(session.published_is_current(&published));
}

const MISSING_PROGRAM: &str = "/nonexistent/definitely-not-here";

fn stdio_raw(cmd: &[&str]) -> RawServerConfig {
    RawServerConfig {
        enabled: true,
        timeout: DEFAULT_TIMEOUT_MS,
        always_load: false,
        transport: RawTransport::Stdio(RawStdioFields {
            command: cmd.iter().map(|s| s.to_string()).collect(),
            environment: HashMap::new(),
        }),
    }
}

fn make_config(entries: Vec<(&str, RawServerConfig)>) -> McpConfig {
    let mut mcp = HashMap::new();
    let mut origins = HashMap::new();
    for (name, cfg) in entries {
        origins.insert(name.to_string(), PathBuf::from("/test/config.toml"));
        mcp.insert(name.to_string(), cfg);
    }
    McpConfig {
        mcp,
        origins,
        ..Default::default()
    }
}

const TOOL_NAME: &str = "srv.tool";
const WIRE_TOOL_NAME: &str = "srv__tool";

/// Counts shutdowns, signals on `call_entered` the moment a `tools/call` begins, and holds
/// the call inside `call_gate` until tests release it. That way tests can meet an in-flight
/// RPC at a known point without polling.
struct FakeTransport {
    name: Arc<str>,
    shutdowns: AtomicUsize,
    call_entered: flume::Sender<()>,
    call_entered_rx: flume::Receiver<()>,
    call_gate: AsyncMutex<()>,
    ends_with: Option<Arc<Barrier>>,
}

impl FakeTransport {
    fn new() -> Arc<Self> {
        Self::ending_with(None)
    }

    fn ending_with(ends_with: Option<Arc<Barrier>>) -> Arc<Self> {
        let (call_entered, call_entered_rx) = flume::bounded(1);
        Arc::new(Self {
            name: Arc::from("fake"),
            shutdowns: AtomicUsize::new(0),
            call_entered,
            call_entered_rx,
            call_gate: AsyncMutex::new(()),
            ends_with,
        })
    }

    fn shutdowns(&self) -> usize {
        self.shutdowns.load(Ordering::SeqCst)
    }
}

impl McpTransport for FakeTransport {
    fn send_request<'a>(
        &'a self,
        method: &'a str,
        _params: Option<Value>,
    ) -> transport::BoxFuture<'a, Result<Value, McpError>> {
        Box::pin(async move {
            if method == "tools/call" {
                let _ = self.call_entered.try_send(());
                let _g = self.call_gate.lock().await;
                Ok(json!({ "content": [{ "type": "text", "text": "ok" }] }))
            } else {
                Ok(Value::Null)
            }
        })
    }
    fn send_notification<'a>(
        &'a self,
        _method: &'a str,
        _params: Option<Value>,
    ) -> transport::BoxFuture<'a, Result<(), McpError>> {
        Box::pin(async move { Ok(()) })
    }
    fn shutdown<'a>(&'a self) -> transport::BoxFuture<'a, ()> {
        self.shutdowns.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            if let Some(told) = &self.ends_with {
                told.wait().await;
            }
        })
    }
    fn server_name(&self) -> &Arc<str> {
        &self.name
    }
}

fn fake_entry(name: &str, transport: Arc<dyn McpTransport>) -> ServerEntry {
    let qualified: Arc<str> = Arc::from(format!("{name}{SEPARATOR}tool"));
    ServerEntry {
        name: name.into(),
        config: None,
        transport_kind: "fake",
        origin: PathBuf::new(),
        status: McpServerStatus::Running,
        transport: Some(transport),
        tools: vec![McpToolDef {
            qualified_name: qualified,
            raw_name: "tool".into(),
            description: String::new(),
            input_schema: json!({}),
        }],
        prompts: Vec::new(),
        attempt: 0,
        connect: None,
        ending: Vec::new(),
    }
}

fn bad_stdio_config(name: &str) -> ServerConfig {
    ServerConfig {
        name: name.into(),
        timeout: Duration::from_secs(1),
        always_load: false,
        transport: Transport::Stdio {
            program: MISSING_PROGRAM.into(),
            args: vec![],
            environment: HashMap::new(),
        },
    }
}

/// Build `inner`, publish it into fresh `ArcSwap`s, and return a live `McpSession` pointing
/// at the same state so tests can hit both the mutation and the read path.
fn setup(entries: Vec<ServerEntry>) -> (McpManagerInner, McpSession) {
    setup_with_defer(entries, 0)
}

fn setup_with_defer(
    entries: Vec<ServerEntry>,
    defer_tools: usize,
) -> (McpManagerInner, McpSession) {
    let inner = McpManagerInner {
        entries,
        generation: 0,
        command_context: None,
        command_producer: None,
        changed: Arc::default(),
    };
    let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
    publish(&inner, &published);
    let handle = McpHandle {
        cmd_tx: flume::unbounded().0,
        published,
        changed: Arc::default(),
        defer_tools,
        ready_rx: Arc::new(ArcSwap::from_pointee(flume::bounded(0).1)),
    };
    (inner, McpSession::new(handle, &[]))
}

#[test]
fn parse_entries_sorts_servers_by_name() {
    let config = make_config(vec![
        ("zeta", stdio_raw(&["z"])),
        ("alpha", stdio_raw(&["a"])),
        ("mid", stdio_raw(&["m"])),
    ]);
    let inner = parse_entries(config, None, None);
    let names: Vec<&str> = inner.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, vec!["alpha", "mid", "zeta"]);
}

fn always_load_entry(name: &str, transport: Arc<dyn McpTransport>) -> ServerEntry {
    let mut raw = stdio_raw(&["echo"]);
    raw.always_load = true;
    let mut entry = fake_entry(name, transport);
    entry.config = Some(parse_server(name.into(), raw).unwrap());
    entry
}

#[test]
fn extend_tools_skips_deferral_at_or_below_threshold() {
    let (_inner, handle) = setup_with_defer(vec![fake_entry("srv", FakeTransport::new())], 1);
    let mut tools = json!([]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(tool_names(&tools), vec![WIRE_TOOL_NAME]);
}

#[test]
fn defer_threshold_ignores_always_load_tools() {
    let (_inner, handle) = setup_with_defer(
        vec![
            always_load_entry("eager", FakeTransport::new()),
            fake_entry("lazy", FakeTransport::new()),
        ],
        1,
    );
    let mut tools = json!([]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(tool_names(&tools), vec!["eager__tool", "lazy__tool"]);
}

#[test]
fn extend_tools_defers_behind_tool_search_by_default() {
    let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
    let mut tools = json!([]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(tool_names(&tools), vec![TOOL_SEARCH_TOOL_NAME]);
    let catalog = tools[0]["description"].as_str().unwrap();
    assert!(catalog.contains("srv: tool"), "catalog groups by server");
    assert!(handle.has_tool(TOOL_NAME), "deferred tools stay callable");
}

#[test]
fn extend_tools_includes_always_load_server_upfront() {
    let (_inner, handle) = setup(vec![
        always_load_entry("eager", FakeTransport::new()),
        fake_entry("lazy", FakeTransport::new()),
    ]);
    let mut tools = json!([]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    let names = tool_names(&tools);
    assert!(names.contains(&"eager__tool"));
    assert!(names.contains(&TOOL_SEARCH_TOOL_NAME));
    assert!(!names.contains(&"lazy__tool"));
}

#[test]
fn search_loads_tools_into_next_extend() {
    let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
    let result = handle
        .search_tools(&ToolFilter::All, "TOOL", CallOrigin::Model)
        .unwrap();
    assert!(result.contains(WIRE_TOOL_NAME), "got: {result}");

    let mut tools = json!([]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(tool_names(&tools), vec![WIRE_TOOL_NAME]);
}

#[test]
fn search_reports_no_match_without_loading() {
    let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
    let result = handle
        .search_tools(
            &ToolFilter::All,
            "nonexistent-capability",
            CallOrigin::Model,
        )
        .unwrap();
    assert!(result.contains(SEARCH_NO_MATCH), "got: {result}");
    let mut tools = json!([]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(tool_names(&tools), vec![TOOL_SEARCH_TOOL_NAME]);
}

#[test]
fn search_caps_loads_and_reports_overflow() {
    let transport: Arc<dyn McpTransport> = FakeTransport::new();
    let mut entry = fake_entry("srv", Arc::clone(&transport));
    entry.tools = (0..MAX_SEARCH_LOADS + 2)
        .map(|i| McpToolDef {
            qualified_name: Arc::from(format!("srv{SEPARATOR}tool-{i}")),
            raw_name: format!("tool-{i}"),
            description: String::new(),
            input_schema: json!({}),
        })
        .collect();
    let (_inner, handle) = setup(vec![entry]);

    let result = handle
        .search_tools(&ToolFilter::All, "tool", CallOrigin::Model)
        .unwrap();
    let expected = format!(
        "{SEARCH_OVERFLOW_PREFIX}`srv__tool-{}`, `srv__tool-{}`",
        MAX_SEARCH_LOADS,
        MAX_SEARCH_LOADS + 1
    );
    assert!(
        result.contains(&expected),
        "overflow must list names: {result}"
    );
}

#[test]
fn search_matches_across_name_and_description_tokens() {
    let tools = vec![
        tool_def("srv", "list_issues", "Find tickets", json!({})),
        tool_def("srv", "create_issue", "Open a ticket", json!({})),
    ];
    let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
    let result = handle
        .search_tools(&ToolFilter::All, "issue", CallOrigin::Model)
        .unwrap();
    let pos = |name: &str| {
        result
            .find(name)
            .unwrap_or_else(|| panic!("'{name}' not in result: {result}"))
    };
    assert!(
        pos("srv__create_issue") < pos("srv__list_issues"),
        "token in both name and description should outscore name alone: {result}"
    );
}

fn entry_with_tools(name: &str, tools: Vec<McpToolDef>) -> ServerEntry {
    let mut entry = fake_entry(name, FakeTransport::new());
    entry.tools = tools;
    entry
}

fn tool_def(server: &str, raw: &str, description: &str, schema: Value) -> McpToolDef {
    McpToolDef {
        qualified_name: Arc::from(format!("{server}{SEPARATOR}{raw}")),
        raw_name: raw.into(),
        description: description.into(),
        input_schema: schema,
    }
}

#[test_case("srv__tool-" ; "wire_name")]
#[test_case("tool-" ; "bare_name_as_shown_in_catalog")]
fn search_exact_name_outranks_keyword_matches(prefix: &str) {
    let tools = (0..MAX_SEARCH_LOADS + 1)
        .map(|i| tool_def("srv", &format!("tool-{i}"), "", json!({})))
        .collect();
    let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
    // Alphabetical tie-break alone would leave the last tool in overflow.
    let last = format!("{prefix}{MAX_SEARCH_LOADS}");
    let result = handle
        .search_tools(&ToolFilter::All, &last, CallOrigin::Model)
        .unwrap();
    let overflow = result
        .lines()
        .find(|l| l.starts_with(SEARCH_OVERFLOW_PREFIX))
        .expect("one match past the cap must overflow");
    assert!(
        result.contains(&format!("srv__tool-{MAX_SEARCH_LOADS}"))
            && !overflow.contains(&format!("tool-{MAX_SEARCH_LOADS}")),
        "exact name must be loaded, not overflowed: {result}"
    );
}

#[test]
fn search_ranks_name_hits_above_description_hits() {
    let tools = vec![
        tool_def("srv", "add_comment", "Comment on an issue", json!({})),
        tool_def("srv", "create_issue", "Open a ticket", json!({})),
    ];
    let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
    let result = handle
        .search_tools(&ToolFilter::All, "issue", CallOrigin::Model)
        .unwrap();
    let pos = |name: &str| {
        result
            .find(name)
            .unwrap_or_else(|| panic!("{name} must match: {result}"))
    };
    assert!(
        pos("srv__create_issue") < pos("srv__add_comment"),
        "name hit must rank above description hit: {result}"
    );
}

#[test]
fn search_multi_word_query_matches_any_keyword() {
    let tools = vec![tool_def(
        "srv",
        "create_pr",
        "Open a pull request",
        json!({}),
    )];
    let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
    let result = handle
        .search_tools(&ToolFilter::All, "pull request", CallOrigin::Model)
        .unwrap();
    assert!(result.contains("srv__create_pr"), "got: {result}");
}

#[test]
fn search_matches_schema_parameter_names() {
    let schema = json!({"type": "object", "properties": {"labels": {"type": "array"}}});
    let tools = vec![tool_def("srv", "update", "Update a thing", schema)];
    let (_inner, handle) = setup(vec![entry_with_tools("srv", tools)]);
    let result = handle
        .search_tools(&ToolFilter::All, "labels", CallOrigin::Model)
        .unwrap();
    assert!(result.contains("srv__update"), "got: {result}");
}

#[test]
fn extend_tools_never_duplicates_existing_names() {
    let (_inner, handle) = setup(vec![always_load_entry("eager", FakeTransport::new())]);
    let mut tools = json!([]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(tool_names(&tools), vec!["eager__tool"]);
}

#[test]
fn new_seeds_loads_only_from_wire_names_in_history() {
    let (_inner, session) = setup(vec![fake_entry("srv", FakeTransport::new())]);
    let tool_use = |name: &str| ContentBlock::tool_use("t", name, json!({}));
    let history = vec![Message {
        role: Role::Assistant,
        content: vec![
            tool_use(WIRE_TOOL_NAME),
            tool_use("read"),
            tool_use("gone__tool"),
        ],
        display_text: None,
        ..Default::default()
    }];
    let restored = McpSession::new(session.handle.clone(), &history);
    let mut tools = json!([]);
    restored.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(
        tool_names(&tools),
        vec![WIRE_TOOL_NAME],
        "only wire names still in the index may load"
    );
}

#[test]
fn mid_session_loads_never_flip_remainder_into_context() {
    let defs = vec![
        tool_def("srv", "alpha", "", json!({})),
        tool_def("srv", "beta", "", json!({})),
        tool_def("srv", "gamma", "", json!({})),
    ];
    let (_inner, handle) = setup_with_defer(vec![entry_with_tools("srv", defs)], 2);
    handle.mark_loaded("srv.alpha", CallOrigin::Model);
    handle.mark_loaded("srv.beta", CallOrigin::Model);
    let mut tools = json!([]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    let names = tool_names(&tools);
    assert!(names.contains(&"srv__alpha") && names.contains(&"srv__beta"));
    assert!(
        !names.contains(&"srv__gamma"),
        "threshold must compare the full index, not the remaining deferred count: {names:?}"
    );
    let catalog = tools
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == TOOL_SEARCH_TOOL_NAME)
        .expect("tool_search must stay while any tool is deferred");
    let description = catalog["description"].as_str().unwrap();
    assert!(description.contains("srv: gamma"), "got: {description}");
}

#[test]
fn mark_loaded_declares_tool_and_drops_empty_catalog() {
    let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
    handle.mark_loaded(TOOL_NAME, CallOrigin::Model);
    let mut tools = json!([]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(
        tool_names(&tools),
        vec![WIRE_TOOL_NAME],
        "loaded tool must be declared; an empty catalog must not be advertised"
    );
}

#[test_case(TOOL_NAME, Some(TOOL_NAME) ; "internal_name")]
#[test_case(WIRE_TOOL_NAME, Some(TOOL_NAME) ; "wire_name")]
#[test_case("read", None ; "native_name")]
#[test_case("gone__tool", None ; "unpublished_server")]
fn resolve_maps_published_names_only(name: &str, expected: Option<&str>) {
    let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
    assert_eq!(handle.resolve(name).as_deref(), expected);
}

/// A nested search loads nothing, so the names it reports are callable
/// right away and never "from your next message".
#[test]
fn nested_search_names_matches_without_promising_a_next_request() {
    let (_inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
    let result = handle
        .search_tools(&ToolFilter::All, "tool", CallOrigin::Nested)
        .unwrap();
    assert!(result.contains(WIRE_TOOL_NAME), "got: {result}");
    assert!(!result.contains(SEARCH_HEADER_MODEL.0), "got: {result}");
}

#[test]
fn existing_wire_name_stays_out_of_catalog() {
    let defs = vec![
        tool_def("srv", "alpha", "", json!({})),
        tool_def("srv", "beta", "", json!({})),
    ];
    let (_inner, handle) = setup(vec![entry_with_tools("srv", defs)]);
    let mut tools = json!([{ "name": "srv__alpha" }]);
    handle.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(
        tool_names(&tools),
        vec!["srv__alpha", TOOL_SEARCH_TOOL_NAME],
        "colliding name must be skipped, not deferred or re-added"
    );
    let catalog = tools[1]["description"].as_str().unwrap();
    assert!(catalog.contains("srv: beta"), "got: {catalog}");
    assert!(!catalog.contains("alpha"), "got: {catalog}");
}

#[test]
fn history_seeding_handles_tool_names_with_double_underscores() {
    let defs = vec![tool_def("srv", "do__thing", "", json!({}))];
    let (_inner, session) = setup(vec![entry_with_tools("srv", defs)]);
    let history = vec![Message {
        role: Role::Assistant,
        content: vec![ContentBlock::tool_use("t", "srv__do__thing", json!({}))],
        display_text: None,
        ..Default::default()
    }];
    let restored = McpSession::new(session.handle.clone(), &history);
    let mut tools = json!([]);
    restored.extend_tools(&ToolFilter::All, &mut tools);
    assert_eq!(
        tool_names(&tools),
        vec!["srv__do__thing"],
        "only the first __ is the server separator"
    );
}

#[test]
fn search_ignores_always_load_tools() {
    let (_inner, handle) = setup(vec![always_load_entry("eager", FakeTransport::new())]);
    let result = handle
        .search_tools(&ToolFilter::All, "tool", CallOrigin::Model)
        .unwrap();
    assert!(
        result.contains(SEARCH_NO_MATCH),
        "always_load tools are already declared: {result}"
    );
}

#[test]
fn search_loads_stay_scoped_to_their_session() {
    let (_inner, session_a) = setup(vec![fake_entry("srv", FakeTransport::new())]);
    let session_b = session_a.fresh();
    session_a
        .search_tools(&ToolFilter::All, "tool", CallOrigin::Model)
        .unwrap();

    let mut tools_a = json!([]);
    session_a.extend_tools(&ToolFilter::All, &mut tools_a);
    assert_eq!(tool_names(&tools_a), vec![WIRE_TOOL_NAME]);

    let mut tools_b = json!([]);
    session_b.extend_tools(&ToolFilter::All, &mut tools_b);
    assert_eq!(tool_names(&tools_b), vec![TOOL_SEARCH_TOOL_NAME]);
}

/// `ready` carries the correctness of connecting in the background: a prompt
/// typed during startup must not ship before the servers settle.
#[test]
fn ready_settles_every_server_status() {
    smol::block_on(async {
        assert!(start_with_config(McpConfig::default()).is_none());

        let mut disabled = stdio_raw(&["unused-disabled-cmd"]);
        disabled.enabled = false;
        let config = make_config(vec![
            ("disabled-srv", disabled),
            ("unparseable-srv", stdio_raw(&[])),
            ("unspawnable-srv", stdio_raw(&[MISSING_PROGRAM])),
        ]);
        let handle = start_with_config(config).unwrap();
        handle.ready().await;

        let infos = handle.reader().load().infos.clone();
        let status = |name: &str| {
            &infos
                .iter()
                .find(|i| i.name == name)
                .unwrap_or_else(|| panic!("{name} must be published"))
                .status
        };
        let failed = |name: &str| matches!(status(name), McpServerStatus::Failed(_));
        assert!(failed("unparseable-srv"));
        assert!(failed("unspawnable-srv"));
        assert_eq!(*status("disabled-srv"), McpServerStatus::Disabled);
    });
}

/// Whoever rests them waits 2 seconds at most, and one of them may need longer. Here neither ends before the
/// other was told to.
#[test]
fn servers_are_all_told_to_end_at_once() {
    let told = Arc::new(Barrier::new(2));
    let transports: Vec<Arc<dyn McpTransport>> = (0..2)
        .map(|_| FakeTransport::ending_with(Some(Arc::clone(&told))) as _)
        .collect();
    let ended = async {
        shutdown_transports(transports).await;
        true
    };
    let hangs = async {
        smol::Timer::after(HANG_GUARD).await;
        false
    };
    assert!(smol::block_on(futures_lite::future::or(ended, hangs)));
}

#[test]
fn servers_rest_until_somebody_begins_again() {
    smol::block_on(async {
        let mut disabled = stdio_raw(&["unused-disabled-cmd"]);
        disabled.enabled = false;
        let config = make_config(vec![
            ("disabled-srv", disabled),
            ("unspawnable-srv", stdio_raw(&[MISSING_PROGRAM])),
        ]);
        let handle = start_with_config(config).unwrap();
        handle.ready().await;
        let is_waiting = |handle: &McpHandle| {
            let infos = &handle.reader().load().infos;
            let mut statuses = infos.iter().map(|info| (&*info.name, &info.status));
            assert!(statuses.any(|it| it == ("disabled-srv", &McpServerStatus::Disabled)));
            let waits = |info: &McpServerInfo| info.status == McpServerStatus::Connecting;
            infos.iter().any(waits)
        };
        assert!(!is_waiting(&handle));

        handle.rest().await;
        assert!(is_waiting(&handle));
        let ready = futures_lite::future::poll_once(handle.ready()).await;
        assert!(ready.is_none(), "a message would go without the tools");

        handle.send(McpCommand::Begin);
        handle.ready().await;
        assert!(!is_waiting(&handle));
    });
}

/// `sleep` spawns fine and never answers `initialize`, so its connect only
/// ends on the request timeout, which outlasts the hang guard. Shutdown has to
/// preempt it, or quitting during startup hangs.
#[cfg(unix)]
fn start_silent_server() -> McpHandle {
    let mut server = stdio_raw(&["sleep", "60"]);
    server.timeout = config::MAX_TIMEOUT_MS;
    let handle = start_with_config(make_config(vec![("slow-srv", server)])).unwrap();
    let servers = handle.reader().load();
    assert_eq!(servers.infos[0].status, McpServerStatus::Connecting);
    handle
}

#[cfg(unix)]
#[test]
fn shutdown_preempts_an_in_flight_connect() {
    const BLOCKED: &str = "shutdown must not wait for an in-flight connect";
    smol::block_on(async {
        let handle = start_silent_server();
        let (ack, acked) = flume::bounded(1);
        handle.send(McpCommand::Shutdown { ack });
        futures_lite::future::or(async { acked.recv_async().await.unwrap() }, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{BLOCKED}");
        })
        .await;
    });
}

/// The second connect replaces the first inside the command loop, so awaiting it
/// there would keep the shutdown queued behind it.
#[cfg(unix)]
#[test]
fn shutdown_preempts_an_in_flight_reconnect() {
    const BLOCKED: &str = "shutdown must not wait for an in-flight reconnect";
    smol::block_on(async {
        let handle = start_silent_server();
        handle.send(McpCommand::Reconnect {
            server: "slow-srv".into(),
        });
        let (ack, acked) = flume::bounded(1);
        handle.send(McpCommand::Shutdown { ack });
        futures_lite::future::or(async { acked.recv_async().await.unwrap() }, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{BLOCKED}");
        })
        .await;
    });
}

/// The first result is already queued when the reconnect replaces it, so
/// cancelling its task is not enough to keep it out.
#[test]
fn superseded_connect_result_is_ignored() {
    smol::block_on(async {
        let (mut inner, handle) = setup(vec![fake_entry("srv", FakeTransport::new())]);
        inner.entries[0].config = Some(bad_stdio_config("srv"));
        let (tx, rx) = flume::unbounded();
        begin_connect(&mut inner.entries[0], 0, &tx);
        let stale = rx.recv_async().await.unwrap();

        handle_reconnect(&mut inner, &handle.published, &tx, "srv").await;
        apply_connected(&mut inner, stale);
        assert_eq!(inner.entries[0].status, McpServerStatus::Connecting);

        apply_connected(&mut inner, rx.recv_async().await.unwrap());
        assert!(matches!(
            inner.entries[0].status,
            McpServerStatus::Failed(_)
        ));
    });
}

/// If a refresh fails, the entry must end up empty. A zombie tool left behind would be
/// handed to the model on the next turn and then try to call into a dead transport.
#[test]
fn failed_refresh_clears_entry() {
    smol::block_on(async {
        let t = FakeTransport::new();
        let (mut inner, handle) = setup(vec![fake_entry("srv", Arc::clone(&t) as _)]);
        inner.entries[0].config = Some(bad_stdio_config("srv"));

        let (tx, rx) = flume::unbounded();

        handle_reconnect(&mut inner, &handle.published, &tx, "srv").await;
        assert!(!handle.has_tool(TOOL_NAME));
        let connected = rx.recv_async().await.unwrap();
        assert!(connected.2.is_err());
        apply_connected(&mut inner, connected);

        let entry = &inner.entries[0];
        assert_eq!(t.shutdowns(), 1);
        assert!(entry.tools.is_empty());
        assert!(entry.prompts.is_empty());
        assert!(entry.transport.is_none());
        assert!(matches!(entry.status, McpServerStatus::Failed(_)));
    });
}

#[test]
fn disable_purges_entry_and_published_view() {
    smol::block_on(async {
        let t = FakeTransport::new();
        let (mut inner, handle) = setup(vec![fake_entry("srv", Arc::clone(&t) as _)]);

        assert!(handle.has_tool(TOOL_NAME));
        let mut tools = json!([]);
        handle.extend_tools(&ToolFilter::All, &mut tools);
        assert_eq!(tools[0]["name"], TOOL_SEARCH_TOOL_NAME);

        let (tx, _rx) = flume::unbounded();
        handle_toggle(&mut inner, &handle.published, &tx, "srv", false).await;
        wait_for_endings(&mut inner).await;

        let entry = &inner.entries[0];
        assert_eq!(t.shutdowns(), 1);
        assert!(entry.tools.is_empty());
        assert!(entry.transport.is_none());
        assert_eq!(entry.status, McpServerStatus::Disabled);
        assert!(!handle.has_tool(TOOL_NAME));
        let mut tools = json!([]);
        handle.extend_tools(&ToolFilter::All, &mut tools);
        assert!(tools.as_array().unwrap().is_empty());
    });
}

/// Regression: the lock-free refactor fixed a case where a tool call held the inner read
/// lock across the transport await, so any in-flight call blocked every publish behind it.
/// The rendezvous here stays deterministic: the call signals on `call_entered`, the test
/// waits for that signal, then calls `publish` while the call is still parked on `call_gate`.
#[test]
fn slow_tool_call_does_not_block_publish() {
    smol::block_on(async {
        let t = FakeTransport::new();
        let (mut inner, handle) = setup(vec![fake_entry("srv", Arc::clone(&t) as _)]);

        let held = t.call_gate.lock().await;
        let entered = t.call_entered_rx.clone();
        let call_handle = {
            let handle = handle.clone();
            let binding = handle
                .tool_bindings(&handle.published_binding())
                .pop()
                .unwrap();
            smol::spawn(async move { handle.call_bound_tool(&binding, &json!({})).await.unwrap() })
        };

        entered.recv_async().await.unwrap();
        inner.generation += 1;
        publish(&inner, &handle.published);
        assert_eq!(handle.reader().load().generation, 1);

        drop(held);
        call_handle.await;
    });
}

/// A server may take its time to end, and another one may run only once, as after `/rc` in the
/// daemon. Resting them waits for both, and for neither longer than it takes.
#[test]
fn a_server_that_is_turned_off_holds_up_no_command() {
    const HELD_UP: &str = "the rest waited for the server that was turned off";
    smol::block_on(async {
        let [slow_ends, once_ends] = [(); 2].map(|()| Arc::new(Barrier::new(2)));
        let slow = FakeTransport::ending_with(Some(Arc::clone(&slow_ends)));
        let once = FakeTransport::ending_with(Some(Arc::clone(&once_ends)));
        let inner = McpManagerInner {
            entries: vec![fake_entry("slow", slow as _), fake_entry("once", once as _)],
            generation: 0,
            command_context: None,
            command_producer: None,
            changed: Arc::default(),
        };
        let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
        let (cmd_tx, cmd_rx) = flume::unbounded();
        let loop_task = smol::spawn(run(inner, published, cmd_rx, flume::bounded(0).0));

        let server = "slow".to_owned();
        let toggle = McpCommand::Toggle {
            server,
            enabled: false,
        };
        cmd_tx.send(toggle).unwrap();
        let (ack, acked) = flume::bounded(1);
        let ready = flume::bounded(0).0;
        cmd_tx.send(McpCommand::Rest { ack, ready }).unwrap();
        let ended = async {
            once_ends.wait().await;
            true
        };
        let hangs = async {
            smol::Timer::after(HANG_GUARD).await;
            false
        };
        assert!(futures_lite::future::or(ended, hangs).await, "{HELD_UP}");
        assert!(acked.try_recv().is_err(), "the slow one still runs");
        slow_ends.wait().await;
        acked.recv_async().await.unwrap();
        drop(cmd_tx);
        loop_task.await;
    });
}

#[test]
fn shutdown_command_drains_and_acks() {
    smol::block_on(async {
        let (t1, t2) = (FakeTransport::new(), FakeTransport::new());
        let inner = McpManagerInner {
            entries: vec![
                fake_entry("a", Arc::clone(&t1) as _),
                fake_entry("b", Arc::clone(&t2) as _),
            ],
            generation: 0,
            command_context: None,
            command_producer: None,
            changed: Arc::default(),
        };
        let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
        let (cmd_tx, cmd_rx) = flume::unbounded();
        let loop_task = smol::spawn(run(
            inner,
            Arc::clone(&published),
            cmd_rx,
            flume::bounded(0).0,
        ));

        let (ack_tx, ack_rx) = flume::bounded(1);
        cmd_tx.send(McpCommand::Shutdown { ack: ack_tx }).unwrap();
        ack_rx.recv_async().await.unwrap();
        loop_task.await;

        assert_eq!(t1.shutdowns(), 1);
        assert_eq!(t2.shutdowns(), 1);
        assert!(
            published
                .load()
                .snapshot
                .infos
                .iter()
                .all(|i| i.tool_count == 0)
        );
    });
}

#[test]
fn command_producer_is_removed_on_every_loop_exit() {
    smol::block_on(async {
        let registry = CommandRegistry::new();
        for explicit_shutdown in [true, false, true, false] {
            let published = Arc::new(ArcSwap::from_pointee(McpPublishedState::default()));
            let producer = registry.create_producer(ProducerPrecedence::Mcp);
            let retained = producer.clone();
            let inner = McpManagerInner {
                entries: Vec::new(),
                generation: 0,
                command_context: Some(McpCommandContext {
                    published: Arc::clone(&published),
                }),
                command_producer: Some(producer),
                changed: Arc::default(),
            };
            let (cmd_tx, cmd_rx) = flume::unbounded();
            let loop_task = smol::spawn(run(inner, published, cmd_rx, flume::bounded(0).0));

            if explicit_shutdown {
                let (ack_tx, ack_rx) = flume::bounded(1);
                cmd_tx.send(McpCommand::Shutdown { ack: ack_tx }).unwrap();
                ack_rx.recv_async().await.unwrap();
            } else {
                drop(cmd_tx);
            }
            loop_task.await;

            assert!(matches!(
                retained.replace(Vec::new()),
                Err(makima_commands::RegistrationError::StaleProducer)
            ));
        }
    });
}

#[test]
fn is_valid_tool_name_enforces_wire_format() {
    use config::is_valid_tool_name;
    // Valid: alphanumeric, underscore, hyphen, 1-64 chars
    assert!(is_valid_tool_name("search"));
    assert!(is_valid_tool_name("web_search"));
    assert!(is_valid_tool_name("my-tool"));
    assert!(is_valid_tool_name(&"a".repeat(64)));
    // Invalid: empty, dots, special chars, too long
    assert!(!is_valid_tool_name(""));
    assert!(!is_valid_tool_name("web.search"));
    assert!(!is_valid_tool_name("admin.delete"));
    assert!(!is_valid_tool_name("tool!"));
    assert!(!is_valid_tool_name("*"));
    assert!(!is_valid_tool_name(&"a".repeat(65)));
}

/// A broken `mcp.toml` loses its servers, so the error names the cause too,
/// as the startup check of the CLI does.
#[test]
fn unknown_server_after_the_merge_carries_the_config_error() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join(PROJECT_DIR)).unwrap();
    let project = ProjectConfig::for_project(dir.path());
    std::fs::write(project.gated_path(GatedFile::Mcp).unwrap(), BROKEN_MCP_TOML).unwrap();
    let started = smol::block_on(start_with_extra_and_commands(
        dir.path(),
        project,
        Vec::new(),
        CommandRegistry::new(),
        &[BLOCKED_TOOL.to_owned()],
        &ToolRegistry::new(),
    ));
    let Err(message) = started else {
        panic!("an unknown server must fail the start");
    };
    assert!(message.contains(UNKNOWN_SERVER_ERR), "{message}");
    assert!(message.contains(MCP_CONFIG_ERR), "{message}");
}
