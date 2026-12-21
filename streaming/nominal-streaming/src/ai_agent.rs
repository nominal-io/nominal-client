//! Reports which AI coding agent, if any, is running the process.
//!
//! Every request sends an [`AI_AGENT_HEADER`] header naming the agent, or `none` when no agent
//! marks the process, so Nominal can tell agent-driven use apart from other use and from releases
//! that never checked. Detection matches the Nominal Python client.

use std::ffi::OsString;

use conjure_http::private::header::HeaderValue;

/// Request header carrying the detected AI coding agent, or [`NO_AI_AGENT`].
pub const AI_AGENT_HEADER: &str = "x-nominal-ai-agent";

/// [`AI_AGENT_HEADER`] value when no agent marks the process.
pub const NO_AI_AGENT: &str = "none";

// Match the Python SDK's marker order. Only use variables set for agent commands,
// since user settings and IDE terminals can also appear in a human's shell.
const AGENT_ENV_VARS: &[(&str, &str)] = &[
    ("KILO_PID", "kilo-code"), // Kilo also sets OPENCODE.
    ("CLAUDE_CODE_CHILD_SESSION", "claude-code"),
    ("CODEX_THREAD_ID", "codex"),
    ("CODEX_SANDBOX", "codex"),
    ("CODEX_CI", "codex"),
    ("CURSOR_AGENT", "cursor"),
    ("GEMINI_CLI", "gemini"),
    ("OPENCODE", "opencode"),
    ("CLINE_ACTIVE", "cline"),
    ("ROO_ACTIVE", "roo-code"),
    ("PI_CODING_AGENT", "pi"),
    ("GOOSE_TERMINAL", "goose"),
    ("QWEN_CODE", "qwen-code"),
    ("CRUSH", "crush"),
    ("JUNIE_SHIM_PATH", "junie"),
];

const FALSE_VALUES: &[&str] = &["0", "false", "no", "off"];
const TRUE_VALUES: &[&str] = &["1", "true", "yes", "on"];
const MAX_VALUE_LEN: usize = 64;

/// The name of the AI coding agent running this process, or `None` when there is none.
///
/// `AI_AGENT` wins and names the agent; a false value such as `0` opts out. Otherwise a known
/// agent's own variable, then a generic `AGENT`, mark the process (`AGENT=1` gives `unknown`).
pub fn detect_ai_agent() -> Option<String> {
    detect_ai_agent_in(|name| std::env::var_os(name))
}

/// The [`AI_AGENT_HEADER`] value: the detected agent reduced to a single bounded token, or
/// [`NO_AI_AGENT`].
pub fn ai_agent_header_value() -> HeaderValue {
    header_value(detect_ai_agent())
}

fn header_value(agent: Option<String>) -> HeaderValue {
    let token: String = agent
        .unwrap_or_default()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "._+-".contains(c) {
                c
            } else {
                '_'
            }
        })
        .take(MAX_VALUE_LEN)
        .collect();
    let token = if token.is_empty() {
        NO_AI_AGENT.to_string()
    } else {
        token
    };
    HeaderValue::from_str(&token).expect("token is a valid header value")
}

fn detect_ai_agent_in(lookup: impl Fn(&str) -> Option<OsString>) -> Option<String> {
    let value = |name: &str| {
        lookup(name)
            .map(|value| value.to_string_lossy().trim().to_string())
            .unwrap_or_default()
    };
    let ai_agent = value("AI_AGENT");
    if FALSE_VALUES.contains(&ai_agent.to_lowercase().as_str()) {
        return None;
    }
    if !ai_agent.is_empty() {
        return Some(ai_agent);
    }
    if let Some((_, agent)) = AGENT_ENV_VARS
        .iter()
        .find(|(var, _)| lookup(var).is_some_and(|value| !value.is_empty()))
    {
        return Some((*agent).to_string());
    }
    let agent = value("AGENT");
    let lowered = agent.to_lowercase();
    if agent.is_empty() || FALSE_VALUES.contains(&lowered.as_str()) {
        None
    } else if TRUE_VALUES.contains(&lowered.as_str()) {
        Some("unknown".to_string())
    } else {
        Some(agent)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn matches_python_client() {
        let cases: Vec<(HashMap<String, String>, Option<String>)> =
            serde_json::from_str(include_str!("../tests/fixtures/ai_agent.json")).unwrap();
        for (env, expected) in cases {
            let agent = detect_ai_agent_in(|name| env.get(name).map(OsString::from));
            assert_eq!(agent, expected, "{env:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_value_still_names_an_agent() {
        use std::os::unix::ffi::OsStringExt;
        let value = OsString::from_vec(vec![b'a', 0xff, b'b']);
        let agent = detect_ai_agent_in(|name| (name == "AI_AGENT").then(|| value.clone()));
        assert_eq!(header_value(agent), "a_b");
    }

    /// The Python client's header value cases.
    #[test]
    fn header_value_is_a_single_bounded_token() {
        let long = format!("my agent (v2)/x{}", "a".repeat(100));
        let cases: &[(Option<&str>, &str)] = &[
            (None, "none"),
            (Some(""), "none"),
            (Some("claude-code"), "claude-code"),
            (Some("devin@1"), "devin_1"),
        ];
        for (agent, expected) in cases {
            assert_eq!(header_value(agent.map(str::to_string)), *expected);
        }
        let expected: String = format!("my_agent__v2__x{}", "a".repeat(100))
            .chars()
            .take(64)
            .collect();
        assert_eq!(header_value(Some(long)), expected.as_str());
    }
}
