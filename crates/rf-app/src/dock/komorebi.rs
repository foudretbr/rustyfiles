//! Komorebi workspaces strip for the Dock's left island (opt-in via `Settings::dock_komorebi_workspaces`, off by default).
//!
//! Uses a single shared event-driven Windows named pipe (`komorebic.exe subscribe-pipe`) for all monitors' Docks so there is no
//! polling while Komorebi is running, and switches workspaces on the clicked monitor with `komorebic.exe focus-monitor-workspace`.
//! Nothing runs when the setting is off, and nothing blocks the UI thread.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::StreamExt as _;
use futures::channel::mpsc::{UnboundedSender, unbounded};
use gpui::{App, Global, Task};
use serde_json::Value;

/// One workspace pill shown on a Dock's left island.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspacePill {
    pub monitor_index: usize,
    pub index: usize,
    pub name: String,
    pub focused: bool,
    pub has_windows: bool,
}

/// Logical dock units for the workspace pills strip.
pub const PILL_H: f32 = 24.0;
pub const PILL_GAP: f32 = 3.0;
pub const START_GAP: f32 = 8.0;

/// Width of one workspace pill in logical dock units.
pub fn pill_width(name: &str) -> f32 {
    let chars = name.chars().count() as f32;
    (chars * 7.5 + 14.0).max(24.0)
}

/// Extra width (logical dock units) that `pills` add to the left island.
pub fn strip_extra(pills: &[WorkspacePill]) -> f32 {
    if pills.is_empty() {
        return 0.0;
    }
    let sum: f32 = pills.iter().map(|p| pill_width(&p.name)).sum();
    START_GAP + sum + (pills.len().saturating_sub(1) as f32) * PILL_GAP
}

/// Normalizes a Windows monitor device name (`\\.\DISPLAY1` -> `DISPLAY1`) for matching against Komorebi's `monitor.name`.
fn normalize_monitor(name: &str) -> &str {
    name.trim().strip_prefix(r"\\.\").unwrap_or(name.trim())
}

/// Parses either a `komorebic state` JSON object or a `komorebic subscribe-pipe` notification (`{ "event": ..., "state": ... }`)
/// and extracts the workspace pills for `monitor_name` (or the focused monitor if `None`).
pub fn parse_state(json: &str, monitor_name: Option<&str>) -> Vec<WorkspacePill> {
    let Ok(root) = serde_json::from_str::<Value>(json) else {
        return Vec::new();
    };
    let state = root.get("state").unwrap_or(&root);
    let Some(monitors) = state.get("monitors").and_then(|m| m.get("elements")).and_then(Value::as_array) else {
        return Vec::new();
    };
    if monitors.is_empty() {
        return Vec::new();
    }

    let focused_mon = state.get("monitors").and_then(|m| m.get("focused")).and_then(Value::as_u64).unwrap_or(0) as usize;
    let matched = monitor_name
        .map(normalize_monitor)
        .filter(|n| !n.is_empty())
        .and_then(|wanted| {
            monitors.iter().enumerate().find(|(_, m)| {
                m.get("name")
                    .and_then(Value::as_str)
                    .is_some_and(|n| normalize_monitor(n).eq_ignore_ascii_case(wanted))
            })
        })
        .or_else(|| monitors.get(focused_mon).map(|m| (focused_mon, m)))
        .or_else(|| monitors.first().map(|m| (0, m)));

    let Some((monitor_index, monitor)) = matched else {
        return Vec::new();
    };
    let focused_ws = monitor
        .get("workspaces")
        .and_then(|w| w.get("focused"))
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    let Some(workspaces) = monitor
        .get("workspaces")
        .and_then(|w| w.get("elements"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };

    workspaces
        .iter()
        .enumerate()
        .map(|(index, ws)| {
            let name = ws
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| (index + 1).to_string());
            let has_tiled = ws
                .get("containers")
                .and_then(|c| c.get("elements"))
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            let has_floating = ws
                .get("floating_windows")
                .and_then(|f| f.get("elements"))
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            WorkspacePill {
                monitor_index,
                index,
                name,
                focused: index == focused_ws,
                has_windows: has_tiled || has_floating,
            }
        })
        .collect()
}

fn komorebic_program() -> &'static str {
    #[cfg(windows)]
    {
        const DEFAULT_PATH: &str = r"C:\Program Files\komorebi\bin\komorebic.exe";
        if std::path::Path::new(DEFAULT_PATH).is_file() {
            return DEFAULT_PATH;
        }
        "komorebic.exe"
    }
    #[cfg(not(windows))]
    {
        "komorebic"
    }
}

fn komorebic_cmd(args: &[&str]) -> std::process::Command {
    let mut cmd = std::process::Command::new(komorebic_program());
    cmd.args(args);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd
}

/// Runs `komorebic state` once without flashing a console window. Returns `None` when Komorebi is not running.
fn fetch_state() -> Option<String> {
    let out = komorebic_cmd(&["state"]).output().ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8(out.stdout).ok()
}

/// Switches Komorebi to `workspace_index` on `monitor_index` on a background thread so the UI thread never waits.
pub fn focus_workspace(monitor_index: usize, workspace_index: usize) {
    let mon = monitor_index.to_string();
    let ws = workspace_index.to_string();
    std::thread::spawn(move || {
        let _ = komorebic_cmd(&["focus-monitor-workspace", &mon, &ws]).status();
    });
}

// ---------------------------------------------------------------- shared named-pipe subscriber

struct KomorebiService {
    stop: Arc<AtomicBool>,
    pipe_name: String,
    last_json: Option<String>,
    _pump: Task<()>,
}

impl Global for KomorebiService {}

/// Latest raw state JSON received from Komorebi, if the shared subscriber is running.
pub(super) fn latest_state(cx: &App) -> Option<&str> {
    cx.try_global::<KomorebiService>().and_then(|s| s.last_json.as_deref())
}

/// Starts or stops the single shared Komorebi subscriber according to `Settings::dock_komorebi_workspaces`.
pub(super) fn on_settings(cx: &mut App) {
    let want = cx.try_global::<crate::settings::Settings>().is_some_and(|s| s.dock_komorebi_workspaces);
    match (want, cx.has_global::<KomorebiService>()) {
        (true, false) => start(cx),
        (false, true) => stop(cx),
        _ => {}
    }
}

/// Stops the shared Komorebi subscriber, unsubscribes its pipe, and clears pills on all monitors' left islands.
pub(super) fn stop(cx: &mut App) {
    if !cx.has_global::<KomorebiService>() {
        return;
    }
    let svc = cx.remove_global::<KomorebiService>();
    svc.stop.store(true, Ordering::SeqCst);
    let pipe_name = svc.pipe_name;
    wake_and_unsubscribe(pipe_name);
    for island in super::host::left_islands(cx) {
        island.update(cx, |v, cx| v.apply_komorebi_state(None, cx));
    }
}

fn start(cx: &mut App) {
    let stop_flag = Arc::new(AtomicBool::new(false));
    let pipe_name = format!("rustyfiles-komorebi-{}", std::process::id());
    let (tx, mut rx) = unbounded::<Option<String>>();

    spawn_pipe_thread(pipe_name.clone(), stop_flag.clone(), tx);

    let pump = cx.spawn(async move |cx| {
        while let Some(raw) = rx.next().await {
            cx.update(|cx| {
                if cx.has_global::<KomorebiService>() {
                    cx.global_mut::<KomorebiService>().last_json = raw.clone();
                }
                for island in super::host::left_islands(cx) {
                    island.update(cx, |v, cx| v.apply_komorebi_state(raw.as_deref(), cx));
                }
            });
        }
    });

    cx.set_global(KomorebiService {
        stop: stop_flag,
        pipe_name,
        last_json: None,
        _pump: pump,
    });
}

#[cfg(windows)]
fn wide_null(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(std::iter::once(0)).collect()
}

#[cfg(windows)]
fn wake_and_unsubscribe(pipe_name: String) {
    let full = format!(r"\\.\pipe\{pipe_name}");
    std::thread::spawn(move || {
        use windows::Win32::Foundation::{CloseHandle, GENERIC_WRITE};
        use windows::Win32::Storage::FileSystem::{CreateFileW, FILE_FLAGS_AND_ATTRIBUTES, FILE_SHARE_NONE, OPEN_EXISTING};
        use windows::core::PCWSTR;
        // Opening the pipe briefly wakes ConnectNamedPipe so the listener thread exits promptly.
        let w = wide_null(&full);
        if let Ok(h) = unsafe { CreateFileW(PCWSTR(w.as_ptr()), GENERIC_WRITE.0, FILE_SHARE_NONE, None, OPEN_EXISTING, FILE_FLAGS_AND_ATTRIBUTES(0), None) } {
            unsafe {
                let _ = CloseHandle(h);
            }
        }
        let _ = komorebic_cmd(&["unsubscribe-pipe", &pipe_name]).status();
    });
}

#[cfg(not(windows))]
fn wake_and_unsubscribe(_pipe_name: String) {}

fn sleep_until_stopped(stop: &AtomicBool, total: Duration) {
    let step = Duration::from_millis(200);
    let mut waited = Duration::ZERO;
    while waited < total && !stop.load(Ordering::Relaxed) {
        std::thread::sleep(step.min(total - waited));
        waited += step;
    }
}

#[cfg(windows)]
fn spawn_pipe_thread(pipe_name: String, stop: Arc<AtomicBool>, tx: UnboundedSender<Option<String>>) {
    use windows::Win32::Foundation::CloseHandle;
    use windows::Win32::Storage::FileSystem::{PIPE_ACCESS_INBOUND, ReadFile};
    use windows::Win32::System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_WAIT,
    };
    use windows::core::PCWSTR;

    let _ = std::thread::Builder::new().name("rf-komorebi-pipe".into()).spawn(move || {
        let full_path = format!(r"\\.\pipe\{pipe_name}");
        let wide_path = wide_null(&full_path);

        while !stop.load(Ordering::Relaxed) {
            let pipe = unsafe {
                CreateNamedPipeW(
                    PCWSTR(wide_path.as_ptr()),
                    PIPE_ACCESS_INBOUND,
                    PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                    1,
                    0,
                    64 * 1024,
                    0,
                    None,
                )
            };
            if pipe.is_invalid() {
                sleep_until_stopped(&stop, Duration::from_secs(5));
                continue;
            }

            // Ask Komorebi to connect to this pipe from a helper thread while we enter ConnectNamedPipe.
            let sub_name = pipe_name.clone();
            let sub_tx = tx.clone();
            let sub_stop = stop.clone();
            let sub_full = full_path.clone();
            std::thread::spawn(move || {
                // Give CreateNamedPipeW/ConnectNamedPipe a brief moment to listen.
                std::thread::sleep(Duration::from_millis(40));
                if sub_stop.load(Ordering::Relaxed) {
                    return;
                }
                let ok = komorebic_cmd(&["subscribe-pipe", &sub_name]).status().is_ok_and(|s| s.success());
                if ok {
                    // Populate all docks immediately before the first Komorebi event fires.
                    if let Some(initial) = fetch_state() {
                        let _ = sub_tx.unbounded_send(Some(initial));
                    }
                } else {
                    // Komorebi is not running yet: wake ConnectNamedPipe so the loop backs off cleanly.
                    let _ = sub_tx.unbounded_send(None);
                    let w = wide_null(&sub_full);
                    use windows::Win32::Foundation::GENERIC_WRITE;
                    use windows::Win32::Storage::FileSystem::{CreateFileW, FILE_FLAGS_AND_ATTRIBUTES, FILE_SHARE_NONE, OPEN_EXISTING};
                    if let Ok(h) = unsafe { CreateFileW(PCWSTR(w.as_ptr()), GENERIC_WRITE.0, FILE_SHARE_NONE, None, OPEN_EXISTING, FILE_FLAGS_AND_ATTRIBUTES(0), None) } {
                        unsafe {
                            let _ = CloseHandle(h);
                        }
                    }
                }
            });

            let connected = unsafe { ConnectNamedPipe(pipe, None) };
            // ERROR_PIPE_CONNECTED (0x80070217) means Komorebi already connected before ConnectNamedPipe ran.
            let _ = connected;

            if !stop.load(Ordering::Relaxed) {
                let mut buf = vec![0u8; 32 * 1024];
                let mut pending = Vec::new();
                let mut received_any = false;
                loop {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let mut n = 0u32;
                    if unsafe { ReadFile(pipe, Some(&mut buf), Some(&mut n), None) }.is_err() || n == 0 {
                        break;
                    }
                    received_any = true;
                    pending.extend_from_slice(&buf[..n as usize]);
                    while let Some(pos) = pending.iter().position(|&b| b == b'\n') {
                        let line: Vec<u8> = pending.drain(..=pos).collect();
                        if let Ok(text) = String::from_utf8(line) {
                            let trimmed = text.trim();
                            if !trimmed.is_empty() {
                                let _ = tx.unbounded_send(Some(trimmed.to_string()));
                            }
                        }
                    }
                    // Guard against malformed unbounded streams without newlines.
                    if pending.len() > 2 * 1024 * 1024 {
                        pending.clear();
                    }
                }
                if !received_any && !stop.load(Ordering::Relaxed) {
                    let _ = tx.unbounded_send(None);
                }
            }

            unsafe {
                let _ = DisconnectNamedPipe(pipe);
                let _ = CloseHandle(pipe);
            }

            if !stop.load(Ordering::Relaxed) {
                sleep_until_stopped(&stop, Duration::from_secs(5));
            }
        }
    });
}

#[cfg(not(windows))]
fn spawn_pipe_thread(_pipe_name: String, _stop: Arc<AtomicBool>, _tx: UnboundedSender<Option<String>>) {}

#[cfg(test)]
mod tests {
    use super::{WorkspacePill, parse_state, pill_width, strip_extra};

    const SAMPLE: &str = r#"{
      "monitors": {
        "focused": 1,
        "elements": [
          {
            "name": "DISPLAY2",
            "workspaces": {
              "focused": 0,
              "elements": [
                { "name": "I", "containers": { "elements": [{}] }, "floating_windows": { "elements": [] } },
                { "name": "II", "containers": { "elements": [] }, "floating_windows": { "elements": [] } }
              ]
            }
          },
          {
            "name": "DISPLAY1",
            "workspaces": {
              "focused": 1,
              "elements": [
                { "name": "I", "containers": { "elements": [] }, "floating_windows": { "elements": [{}] } },
                { "name": "II", "containers": { "elements": [{}] }, "floating_windows": { "elements": [] } },
                { "name": "III", "containers": { "elements": [] }, "floating_windows": { "elements": [] } }
              ]
            }
          }
        ]
      }
    }"#;

    #[test]
    fn parses_matching_monitor_and_strips_win32_device_prefix() {
        let pills = parse_state(SAMPLE, Some(r"\\.\DISPLAY2"));
        assert_eq!(
            pills,
            vec![
                WorkspacePill { monitor_index: 0, index: 0, name: "I".into(), focused: true, has_windows: true },
                WorkspacePill { monitor_index: 0, index: 1, name: "II".into(), focused: false, has_windows: false },
            ]
        );
    }

    #[test]
    fn falls_back_to_focused_monitor_when_no_name_given() {
        let pills = parse_state(SAMPLE, None);
        assert_eq!(pills.len(), 3);
        assert_eq!(pills[0].monitor_index, 1);
        assert!(pills[0].has_windows, "floating windows count as occupied");
        assert!(pills[1].focused);
        assert!(!pills[2].has_windows);
    }

    #[test]
    fn parses_subscribe_pipe_event_wrapper() {
        let wrapped = format!(r#"{{"event":{{"type":"FocusWorkspaceNumber","content":1}},"state":{SAMPLE}}}"#);
        let pills = parse_state(&wrapped, Some(r"\\.\DISPLAY1"));
        assert_eq!(pills.len(), 3);
        assert_eq!(pills[1].monitor_index, 1);
        assert!(pills[1].focused);
    }

    #[test]
    fn invalid_json_returns_empty() {
        assert!(parse_state("not json", None).is_empty());
        assert_eq!(strip_extra(&[]), 0.0);
        assert!(pill_width("I") >= 24.0);
        assert!(strip_extra(&parse_state(SAMPLE, None)) > 70.0);
    }
}
