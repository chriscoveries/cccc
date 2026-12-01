use cccc_contracts::ActorRole;
use cccc_core::owned_mcp::{CASE_MCP_PROFILE_KEY, CaseMcpProfile, ManagedAuthorization};
use cccc_core::{GroupDoc, GroupStore, HomeLayout, inbox, ledger};
use serde_json::{Map, Value};

pub(crate) fn tool_allowed(profile: CaseMcpProfile, role: ActorRole, tool: &str) -> bool {
    match (profile, role) {
        (CaseMcpProfile::InboxReplyV1, ActorRole::Foreman | ActorRole::Peer) => {
            matches!(tool, "cccc_inbox_read" | "cccc_message_reply")
        }
    }
}

pub(crate) fn restrict_catalog(tools: &mut Vec<Value>, profile: CaseMcpProfile, role: ActorRole) {
    tools.retain(|tool| {
        tool["name"]
            .as_str()
            .is_some_and(|name| tool_allowed(profile, role, name))
    });
    for tool in tools {
        match tool["name"].as_str() {
            Some("cccc_inbox_read") => {
                tool["description"] = "Read and consume this enrolled Actor's same-Group Mail Inbox. The Group and Actor are fixed by the host.".into();
                if let Some(properties) = tool["inputSchema"]["properties"].as_object_mut() {
                    properties.remove("group_id");
                    properties.remove("actor_id");
                }
            }
            Some("cccc_message_reply") => {
                tool["description"] = "Reply locally to a genuine same-Group message addressed to this Actor. The host fixes the Group, Actor, and original local recipient; Connect and cross-Group events cannot be replied to.".into();
                if let Some(properties) = tool["inputSchema"]["properties"].as_object_mut() {
                    for key in [
                        "group_id",
                        "actor_id",
                        "to",
                        "refs",
                        "suggested_user_message",
                    ] {
                        properties.remove(key);
                    }
                }
            }
            _ => {}
        }
    }
}

pub(crate) fn filter_local_inbox_projection(
    result: &mut Value,
    group_id: &str,
) -> Result<(), String> {
    let payload = result
        .get_mut("structuredContent")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| "case inbox response has no structured payload".to_owned())?;
    let messages = payload
        .get_mut("messages")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| "case inbox response has no message list".to_owned())?;
    messages.retain(|message| {
        message.get("group_id").and_then(Value::as_str) == Some(group_id)
            && message.get("kind").and_then(Value::as_str) == Some("chat.message")
            && !message
                .get("by")
                .and_then(Value::as_str)
                .is_some_and(|by| by.starts_with("connect:"))
            && ![
                "connect_message",
                "src_group_id",
                "src_event_id",
                "dst_group_id",
                "dst_to",
                "dst_reply_to",
            ]
            .iter()
            .any(|key| message.pointer(&format!("/data/{key}")).is_some())
    });
    let rendered = serde_json::to_string_pretty(payload)
        .map_err(|_| "case inbox response could not be encoded".to_owned())?;
    if let Some(text) = result
        .get_mut("content")
        .and_then(Value::as_array_mut)
        .and_then(|content| content.first_mut())
        .and_then(|block| block.get_mut("text"))
    {
        *text = rendered.into();
    }
    Ok(())
}

pub(crate) fn validate_context(
    authorization: &ManagedAuthorization,
    group: &GroupDoc,
) -> Result<ActorRole, String> {
    if group.group_id != authorization.group_id
        || group.generation != authorization.group_generation
    {
        return Err("managed MCP Group binding is no longer current".into());
    }
    let actor = group
        .actors
        .iter()
        .find(|actor| actor.id == authorization.actor_id)
        .filter(|actor| actor.created_at == authorization.actor_created_at && actor.enabled)
        .ok_or_else(|| "managed MCP Actor binding is no longer current".to_owned())?;
    let role = cccc_core::actors::effective_role(group, &actor.id)
        .ok_or_else(|| "managed MCP Actor has no current role".to_owned())?;
    let configured = CaseMcpProfile::from_group(group).map_err(|error| error.to_string())?;
    if configured != authorization.case_profile {
        return Err(
            "managed MCP case profile changed; restart the Actor to apply enrollment".into(),
        );
    }
    if authorization.case_profile.is_some() && group.generation.trim().is_empty() {
        return Err("managed MCP case profile requires a Group generation".into());
    }
    Ok(role)
}

pub(crate) fn validate_reply_target(
    home: &HomeLayout,
    authorization: &ManagedAuthorization,
    arguments: &Map<String, Value>,
) -> Result<(), String> {
    let allowed = [
        "group_id",
        "actor_id",
        "by",
        "event_id",
        "reply_to",
        "text",
        "mode",
        "insight",
        "client_id",
        "idempotency_key",
        "quote_text",
    ];
    if let Some(key) = arguments
        .keys()
        .find(|key| !allowed.contains(&key.as_str()))
    {
        return Err(format!("managed case replies cannot set {key}"));
    }
    let event_id = match (
        arguments.get("event_id").and_then(Value::as_str),
        arguments.get("reply_to").and_then(Value::as_str),
    ) {
        (Some(event_id), Some(reply_to)) if event_id.trim() != reply_to.trim() => {
            return Err("event_id and reply_to must identify the same local event".into());
        }
        (Some(event_id), _) => event_id.trim(),
        (_, Some(reply_to)) => reply_to.trim(),
        _ => return Err("a local event_id is required".into()),
    };
    if event_id.is_empty() {
        return Err("a local event_id is required".into());
    }

    let store = GroupStore::new(home.clone()).map_err(|error| error.to_string())?;
    let group = store
        .load(&authorization.group_id)
        .map_err(|_| "managed MCP Group is unavailable".to_owned())?;
    let role = validate_context(authorization, &group)?;
    let Some(profile) = authorization.case_profile else {
        return Err("managed MCP reply is outside the enrolled role scope".into());
    };
    if !tool_allowed(profile, role, "cccc_message_reply") {
        return Err("managed MCP reply is outside the enrolled role scope".into());
    }
    let actor = group
        .actors
        .iter()
        .find(|actor| actor.id == authorization.actor_id)
        .expect("validated actor");
    let path = store
        .ledger_path(&authorization.group_id)
        .map_err(|error| error.to_string())?;
    let target = ledger::inspect_status(&path, |events, actor_generations, event_positions| {
        let target = events.iter().find(|event| event.id == event_id).cloned();
        let Some(target) = target else {
            return None;
        };
        let current_actor_event = inbox::actor_generation_contains(
            actor_generations,
            event_positions,
            &authorization.actor_id,
            &target,
        )
        .unwrap_or_else(|| actor.created_at.is_empty() || actor.created_at <= target.ts);
        Some((target, current_actor_event))
    })
    .map_err(|_| "the local reply target could not be verified".to_owned())?
    .filter(|(event, current_actor_event)| {
        *current_actor_event
            && event.group_id == authorization.group_id
            && event.kind == "chat.message"
            && ![
                "connect_message",
                "src_group_id",
                "src_event_id",
                "dst_group_id",
                "dst_to",
                "dst_reply_to",
            ]
            .iter()
            .any(|key| event.data.contains_key(*key))
            && inbox::is_for_actor(&group, event, &authorization.actor_id)
    });
    if target.is_none() {
        return Err(
            "reply target must be a genuine current same-Group message addressed to this Actor"
                .into(),
        );
    }
    Ok(())
}

pub(crate) fn authorize_tool_call(
    home: &HomeLayout,
    authorization: &ManagedAuthorization,
    role: ActorRole,
    name: &str,
    arguments: &Map<String, Value>,
) -> Result<(), String> {
    let Some(profile) = authorization.case_profile else {
        return Ok(());
    };
    if !tool_allowed(profile, role, name) {
        return Err(format!(
            "{name} is outside the enrolled managed MCP role scope"
        ));
    }
    let allowed = match name {
        "cccc_inbox_read" => &["group_id", "actor_id", "by", "limit"][..],
        "cccc_message_reply" => &[
            "group_id",
            "actor_id",
            "by",
            "event_id",
            "reply_to",
            "text",
            "mode",
            "insight",
            "client_id",
            "idempotency_key",
            "quote_text",
        ][..],
        _ => &[][..],
    };
    if let Some(key) = arguments
        .keys()
        .find(|key| !allowed.contains(&key.as_str()))
    {
        return Err(format!("managed case tool cannot set {key}"));
    }
    if name == "cccc_message_reply" {
        validate_reply_target(home, authorization, arguments)?;
    }
    Ok(())
}

pub(crate) fn validate_explicit_identity(
    authorization: &ManagedAuthorization,
    arguments: &Map<String, Value>,
) -> Result<(), String> {
    for (key, expected) in [
        ("group_id", authorization.group_id.as_str()),
        ("actor_id", authorization.actor_id.as_str()),
        ("by", authorization.actor_id.as_str()),
    ] {
        if arguments
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|value| value != expected)
        {
            return Err(format!("managed case tool cannot change its bound {key}"));
        }
    }
    Ok(())
}

pub(crate) fn context_profile_from_group(
    group: &GroupDoc,
) -> Result<Option<CaseMcpProfile>, String> {
    CaseMcpProfile::from_group(group)
        .map_err(|error| format!("invalid {CASE_MCP_PROFILE_KEY} host policy: {error}"))
}
