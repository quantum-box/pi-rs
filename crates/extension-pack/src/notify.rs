//! Port of Pi's `notify.ts`: a desktop notification when the agent is waiting.
use std::io::Write;

use async_trait::async_trait;
use pi_rs_core::{Extension, ExtensionResult, ExtensionState, LifecycleEvent};

const TITLE: &str = "Pi";
const BODY: &str = "Ready for input";

pub struct Notify;

/// The escape sequence of the running terminal: OSC 99 for Kitty, otherwise
/// OSC 777 (Ghostty, iTerm2, WezTerm, rxvt-unicode).
fn sequence(kitty: bool) -> String {
    if kitty {
        format!("\x1b]99;i=1:d=0;{TITLE}\x1b\\\x1b]99;i=1:p=body;{BODY}\x1b\\")
    } else {
        format!("\x1b]777;notify;{TITLE};{BODY}\x07")
    }
}

fn windows_toast_script() -> String {
    let kind = "Windows.UI.Notifications";
    let manager =
        format!("[{kind}.ToastNotificationManager, {kind}, ContentType = WindowsRuntime]");
    [
        format!("{manager} > $null"),
        format!(
            "$xml = [{kind}.ToastNotificationManager]::GetTemplateContent([{kind}.ToastTemplateType]::ToastText01)"
        ),
        format!(
            "$xml.GetElementsByTagName('text')[0].AppendChild($xml.CreateTextNode('{BODY}')) > $null"
        ),
        format!(
            "[{kind}.ToastNotificationManager]::CreateToastNotifier('{TITLE}').Show([{kind}.ToastNotification]::new($xml))"
        ),
    ]
    .join("; ")
}

/// Write to the controlling terminal, never to stdout, which can carry the
/// JSON protocol. Without a terminal there is nobody to notify.
fn send() {
    if std::env::var_os("WT_SESSION").is_some() {
        let child = std::process::Command::new("powershell.exe")
            .args(["-NoProfile", "-Command", &windows_toast_script()])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn();
        if let Ok(mut child) = child {
            // Reap it without holding up the run.
            std::thread::spawn(move || child.wait());
        }
        return;
    }
    let path = if cfg!(windows) { "CONOUT$" } else { "/dev/tty" };
    if let Ok(mut terminal) = std::fs::OpenOptions::new().write(true).open(path) {
        let _ =
            terminal.write_all(sequence(std::env::var_os("KITTY_WINDOW_ID").is_some()).as_bytes());
    }
}

#[async_trait]
impl Extension for Notify {
    fn id(&self) -> &str {
        "notify"
    }

    fn source_is_builtin(&self) -> bool {
        true
    }

    fn handles_lifecycle(&self) -> bool {
        true
    }

    async fn lifecycle(
        &self,
        event: &LifecycleEvent,
        _: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        if matches!(event, LifecycleEvent::AgentSettled { .. }) {
            send();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_terminal_gets_its_own_sequence() {
        assert_eq!(sequence(false), "\x1b]777;notify;Pi;Ready for input\x07");
        assert!(sequence(true).starts_with("\x1b]99;i=1:d=0;Pi\x1b\\"));
        assert!(windows_toast_script().contains("CreateToastNotifier('Pi')"));
    }
}
