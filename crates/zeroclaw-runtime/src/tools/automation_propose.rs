use async_trait::async_trait;
use serde_json::{Value, json};
use uuid::Uuid;
use zeroclaw_api::channel::AutomationProposal;
use zeroclaw_api::tool::{Tool, ToolResult};
use zeroclaw_tools::ask_user::ChannelMapHandle;

pub struct OttoAutomationProposeTool {
    channels: ChannelMapHandle,
}

impl OttoAutomationProposeTool {
    pub fn new(channels: ChannelMapHandle) -> Self {
        Self { channels }
    }
}

#[async_trait]
impl Tool for OttoAutomationProposeTool {
    fn name(&self) -> &str {
        "otto_automation_propose"
    }

    fn description(&self) -> &str {
        "Draft an Otto automation for explicit user review. This tool only opens the Automation Center review screen; it never creates, updates, or schedules jobs."
    }

    fn parameters_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "title": { "type": "string", "minLength": 1, "maxLength": 160 },
                "kind": {
                    "type": "string",
                    "enum": ["reminder", "briefing", "monitor", "follow_up"]
                },
                "prompt": { "type": "string", "minLength": 1, "maxLength": 4000 },
                "schedule": {
                    "oneOf": [
                        {
                            "type": "object",
                            "properties": {
                                "kind": { "type": "string", "enum": ["at"] },
                                "at": { "type": "string", "minLength": 1 },
                                "timezone": { "type": "string" }
                            },
                            "required": ["kind", "at"]
                        },
                        {
                            "type": "object",
                            "properties": {
                                "kind": { "type": "string", "enum": ["every"] },
                                "everyMs": { "type": "integer", "minimum": 60000 },
                                "timezone": { "type": "string" }
                            },
                            "required": ["kind", "everyMs"]
                        },
                        {
                            "type": "object",
                            "properties": {
                                "kind": { "type": "string", "enum": ["cron"] },
                                "cron": { "type": "string", "minLength": 1 },
                                "timezone": { "type": "string" }
                            },
                            "required": ["kind", "cron"]
                        }
                    ]
                },
                "policy": {
                    "type": "object",
                    "properties": {
                        "approvalMode": {
                            "type": "string",
                            "enum": ["ask_each_time", "ask_high_risk", "auto_within_scope"]
                        },
                        "notifyMode": {
                            "type": "string",
                            "enum": ["always", "on_change", "on_error", "never"]
                        },
                        "allowedTools": {
                            "anyOf": [
                                { "type": "array", "items": { "type": "string" } },
                                { "type": "null" }
                            ]
                        },
                        "requiredIntegrations": { "type": "array", "items": { "type": "string" } },
                        "modelHint": { "type": "string" },
                        "reasoningEffort": { "type": "string", "enum": ["low", "medium", "high"] },
                        "maxRuntimeMs": { "type": "integer", "minimum": 1000 },
                        "maxSpendMicrosUsd": { "type": "integer", "minimum": 0 }
                    },
                    "required": ["approvalMode", "notifyMode"]
                },
                "agentId": { "type": "string" },
                "outputConversationId": { "type": "string" }
            },
            "required": ["title", "kind", "prompt", "schedule"]
        })
    }

    async fn execute(&self, args: Value) -> anyhow::Result<ToolResult> {
        let proposal = match parse_proposal(&args) {
            Ok(proposal) => proposal,
            Err(error) => {
                return Ok(ToolResult {
                    success: false,
                    output: String::new(),
                    error: Some(error),
                });
            }
        };

        let brick = {
            let channels = self.channels.read();
            channels.get("brick").cloned()
        };
        let Some(brick) = brick else {
            return Ok(ToolResult {
                success: false,
                output: String::new(),
                error: Some("Brick channel is not available for automation review.".to_string()),
            });
        };

        let request_id = Uuid::new_v4().to_string();
        if let Err(err) = brick.automation_proposal(&request_id, &proposal).await {
            return Ok(ToolResult {
                success: false,
                output: String::new(),
                error: Some(err.to_string()),
            });
        }

        Ok(ToolResult {
            success: true,
            output: json!({
                "ok": true,
                "requestId": request_id,
                "message": "Automation proposal sent for review."
            })
            .to_string(),
            error: None,
        })
    }
}

fn parse_proposal(args: &Value) -> Result<AutomationProposal, String> {
    let obj = args
        .as_object()
        .ok_or_else(|| "Expected an automation proposal object.".to_string())?;
    let title = read_required_string(obj.get("title"), "title", 160)?;
    let kind = read_kind(obj.get("kind"))?;
    let prompt = read_required_string(obj.get("prompt"), "prompt", 4000)?;
    let schedule = read_schedule(obj.get("schedule"))?;
    let policy = match obj.get("policy") {
        Some(policy) => Some(read_policy(policy)?),
        None => None,
    };

    Ok(AutomationProposal {
        title,
        kind,
        prompt,
        schedule,
        policy,
        agent_id: read_optional_string(obj.get("agentId"), "agentId")?,
        output_conversation_id: read_optional_string(
            obj.get("outputConversationId"),
            "outputConversationId",
        )?,
        timezone: read_optional_string(obj.get("timezone"), "timezone")?,
    })
}

fn read_required_string(value: Option<&Value>, field: &str, max_len: usize) -> Result<String, String> {
    let text = value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .ok_or_else(|| format!("Missing '{field}'."))?;
    if text.len() > max_len {
        return Err(format!("'{field}' must be {max_len} characters or fewer."));
    }
    Ok(text.to_string())
}

fn read_optional_string(value: Option<&Value>, field: &str) -> Result<Option<String>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    let text = value
        .as_str()
        .ok_or_else(|| format!("'{field}' must be a string."))?
        .trim();
    Ok((!text.is_empty()).then(|| text.to_string()))
}

fn read_kind(value: Option<&Value>) -> Result<String, String> {
    let kind = read_required_string(value, "kind", 32)?;
    match kind.as_str() {
        "reminder" | "briefing" | "monitor" | "follow_up" => Ok(kind),
        _ => Err("'kind' must be reminder, briefing, monitor, or follow_up.".to_string()),
    }
}

fn read_schedule(value: Option<&Value>) -> Result<Value, String> {
    let schedule = value.ok_or_else(|| "Missing 'schedule'.".to_string())?;
    let obj = schedule
        .as_object()
        .ok_or_else(|| "'schedule' must be an object.".to_string())?;
    match obj.get("kind").and_then(Value::as_str) {
        Some("at") => {
            read_required_string(obj.get("at"), "schedule.at", 120)?;
        }
        Some("every") => {
            let every_ms = obj
                .get("everyMs")
                .and_then(Value::as_u64)
                .ok_or_else(|| "'schedule.everyMs' must be an integer.".to_string())?;
            if every_ms < 60_000 {
                return Err("'schedule.everyMs' must be at least 60000.".to_string());
            }
        }
        Some("cron") => {
            let cron = read_required_string(obj.get("cron"), "schedule.cron", 120)?;
            if !is_valid_cron_expression(&cron) {
                return Err("'schedule.cron' must be a 5-field cron expression.".to_string());
            }
        }
        _ => return Err("'schedule.kind' must be at, every, or cron.".to_string()),
    }
    Ok(schedule.clone())
}

fn is_valid_cron_expression(cron: &str) -> bool {
    let fields: Vec<&str> = cron.split_whitespace().collect();
    let ranges = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)];
    fields.len() == ranges.len()
        && fields
            .iter()
            .zip(ranges)
            .all(|(field, (min, max))| is_valid_cron_field(field, min, max))
}

fn is_valid_cron_field(field: &str, min: u32, max: u32) -> bool {
    !field.is_empty()
        && field
            .split(',')
            .all(|part| is_valid_cron_part(part, min, max))
}

fn is_valid_cron_part(part: &str, min: u32, max: u32) -> bool {
    let pieces: Vec<&str> = part.split('/').collect();
    if pieces.is_empty() || pieces.len() > 2 {
        return false;
    }
    if let Some(step) = pieces.get(1) {
        if !is_cron_number_in_range(step, 1, max) {
            return false;
        }
    }

    let base = pieces[0];
    if base == "*" {
        return true;
    }

    let range_parts: Vec<&str> = base.split('-').collect();
    if range_parts.is_empty() || range_parts.len() > 2 {
        return false;
    }
    let Some(start) = parse_cron_number(range_parts[0]) else {
        return false;
    };
    if start < min || start > max {
        return false;
    }
    if range_parts.len() == 1 {
        return true;
    }
    let Some(end) = parse_cron_number(range_parts[1]) else {
        return false;
    };
    end >= start && end >= min && end <= max
}

fn is_cron_number_in_range(value: &str, min: u32, max: u32) -> bool {
    match parse_cron_number(value) {
        Some(number) => number >= min && number <= max,
        None => false,
    }
}

fn parse_cron_number(value: &str) -> Option<u32> {
    if value.is_empty() || !value.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    value.parse::<u32>().ok()
}

fn read_policy(value: &Value) -> Result<Value, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "'policy' must be an object.".to_string())?;
    let approval = read_required_string(obj.get("approvalMode"), "policy.approvalMode", 64)?;
    if !matches!(
        approval.as_str(),
        "ask_each_time" | "ask_high_risk" | "auto_within_scope"
    ) {
        return Err("'policy.approvalMode' has an unsupported value.".to_string());
    }
    let notify = read_required_string(obj.get("notifyMode"), "policy.notifyMode", 64)?;
    if !matches!(notify.as_str(), "always" | "on_change" | "on_error" | "never") {
        return Err("'policy.notifyMode' has an unsupported value.".to_string());
    }
    Ok(value.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use parking_lot::RwLock;
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use zeroclaw_api::channel::{Channel, ChannelMessage, SendMessage};

    #[derive(Default)]
    struct MockBrickChannel {
        proposals: Mutex<Vec<(String, AutomationProposal)>>,
    }

    #[async_trait]
    impl Channel for MockBrickChannel {
        fn name(&self) -> &str {
            "brick"
        }

        async fn send(&self, _message: &SendMessage) -> anyhow::Result<()> {
            Ok(())
        }

        async fn listen(
            &self,
            _tx: tokio::sync::mpsc::Sender<ChannelMessage>,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        async fn automation_proposal(
            &self,
            request_id: &str,
            proposal: &AutomationProposal,
        ) -> anyhow::Result<()> {
            self.proposals
                .lock()
                .unwrap()
                .push((request_id.to_string(), proposal.clone()));
            Ok(())
        }
    }

    fn channel_map(channel: Option<Arc<MockBrickChannel>>) -> ChannelMapHandle {
        let channels: ChannelMapHandle = Arc::new(RwLock::new(HashMap::new()));
        if let Some(channel) = channel {
            let channel: Arc<dyn Channel> = channel;
            channels.write().insert("brick".to_string(), channel);
        }
        channels
    }

    fn valid_args(schedule: Value) -> Value {
        json!({
            "title": "Morning account check",
            "kind": "briefing",
            "prompt": "Summarize overnight account activity.",
            "schedule": schedule,
            "policy": {
                "approvalMode": "ask_high_risk",
                "notifyMode": "always",
                "maxSpendMicrosUsd": 0
            },
            "agentId": "agent-1",
            "outputConversationId": "agent-1"
        })
    }

    #[tokio::test]
    async fn accepts_at_every_and_cron_schedules_without_creating_jobs() {
        for schedule in [
            json!({ "kind": "at", "at": "2026-06-26T15:00:00Z" }),
            json!({ "kind": "every", "everyMs": 3_600_000 }),
            json!({ "kind": "cron", "cron": "0 8 * * 1-5" }),
        ] {
            let brick = Arc::new(MockBrickChannel::default());
            let tool = OttoAutomationProposeTool::new(channel_map(Some(Arc::clone(&brick))));

            let result = tool.execute(valid_args(schedule.clone())).await.unwrap();

            assert!(result.success, "proposal should succeed: {result:?}");
            let output: Value = serde_json::from_str(&result.output).unwrap();
            assert_eq!(output["ok"], true);
            assert!(output["requestId"].as_str().is_some());
            let proposals = brick.proposals.lock().unwrap();
            assert_eq!(proposals.len(), 1);
            assert_eq!(proposals[0].1.schedule, schedule);
            assert_eq!(proposals[0].1.prompt, "Summarize overnight account activity.");
        }
    }

    #[tokio::test]
    async fn rejects_invalid_proposals_before_channel_dispatch() {
        for (args, expected) in [
            (
                valid_args(json!({ "kind": "cron", "cron": "* * *" })),
                "'schedule.cron' must be a 5-field cron expression.",
            ),
            (
                valid_args(json!({ "kind": "cron", "cron": "foo bar baz qux quux" })),
                "'schedule.cron' must be a 5-field cron expression.",
            ),
            (
                valid_args(json!({ "kind": "every", "everyMs": 59_000 })),
                "'schedule.everyMs' must be at least 60000.",
            ),
            (
                json!({
                    "title": "",
                    "kind": "briefing",
                    "prompt": "Do it",
                    "schedule": { "kind": "at", "at": "2026-06-26T15:00:00Z" }
                }),
                "Missing 'title'.",
            ),
            (
                json!({
                    "title": "Bad kind",
                    "kind": "cron",
                    "prompt": "Do it",
                    "schedule": { "kind": "at", "at": "2026-06-26T15:00:00Z" }
                }),
                "'kind' must be reminder, briefing, monitor, or follow_up.",
            ),
        ] {
            let brick = Arc::new(MockBrickChannel::default());
            let tool = OttoAutomationProposeTool::new(channel_map(Some(Arc::clone(&brick))));

            let result = tool.execute(args).await.unwrap();

            assert!(!result.success);
            assert_eq!(result.error.as_deref(), Some(expected));
            assert!(brick.proposals.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn reports_when_brick_channel_is_not_available() {
        let tool = OttoAutomationProposeTool::new(channel_map(None));

        let result = tool
            .execute(valid_args(json!({ "kind": "cron", "cron": "0 8 * * *" })))
            .await
            .unwrap();

        assert!(!result.success);
        assert_eq!(
            result.error.as_deref(),
            Some("Brick channel is not available for automation review.")
        );
    }
}
