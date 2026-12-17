use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use tokio::sync::mpsc::UnboundedSender;
use tokio::task::AbortHandle;

use crate::core::health::{Issue, Scan};
use crate::core::kubeconfig::{ContextInfo, TuiViewState};
use crate::core::rows::{Health, Row};
use crate::core::state::{AppState, ForwardInfo, KindRef};
use crate::env::{Env, EnvChoice, resolve_env};
use crate::k8s::{self, AppEvent, ClusterSummary, WatchUpdate};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Screen {
    Overview,
    Resources,
    Utilization,
    Containers,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UtilizationPane {
    Nodes,
    Pods,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UtilizationSort {
    CpuDesc,
    MemDesc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Focus {
    Sidebar,
    Main,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverviewPane {
    Clusters,
    Issues,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceSort {
    NameAsc,
    AgeNewestFirst,
    AgeOldestFirst,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DragTarget {
    Sidebar,
    OverviewSplit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum YamlViewMode {
    Raw,
    Decoded,
    Interpreted,
    ManagedFields,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiffLine {
    Context(String),
    Added(String),
    Removed(String),
}

pub fn compute_line_diff(old: &[String], new: &[String]) -> Vec<DiffLine> {
    let n = old.len();
    let m = new.len();
    if n == 0 {
        return new.iter().map(|l| DiffLine::Added(l.clone())).collect();
    }
    if m == 0 {
        return old.iter().map(|l| DiffLine::Removed(l.clone())).collect();
    }
    // Guard against huge inputs (> 1000x1000) by falling back to simple removed/added.
    if n.saturating_mul(m) > 1_000_000 {
        let mut out: Vec<DiffLine> = old.iter().map(|l| DiffLine::Removed(l.clone())).collect();
        out.extend(new.iter().map(|l| DiffLine::Added(l.clone())));
        return out;
    }

    let mut dp = vec![vec![0usize; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            dp[i][j] = if old[i] == new[j] {
                dp[i + 1][j + 1] + 1
            } else {
                dp[i + 1][j].max(dp[i][j + 1])
            };
        }
    }

    let mut out = Vec::with_capacity(n + m);
    let (mut i, mut j) = (0, 0);
    while i < n && j < m {
        if old[i] == new[j] {
            out.push(DiffLine::Context(old[i].clone()));
            i += 1;
            j += 1;
        } else if dp[i + 1][j] >= dp[i][j + 1] {
            out.push(DiffLine::Removed(old[i].clone()));
            i += 1;
        } else {
            out.push(DiffLine::Added(new[j].clone()));
            j += 1;
        }
    }
    while i < n {
        out.push(DiffLine::Removed(old[i].clone()));
        i += 1;
    }
    while j < m {
        out.push(DiffLine::Added(new[j].clone()));
        j += 1;
    }
    out
}

pub const DEFAULT_SIDEBAR_WIDTH: u16 = 30;
pub const DEFAULT_OVERVIEW_SPLIT_PCT: u16 = 48;

#[derive(Debug, Clone)]
pub struct ContainersViewState {
    pub context: String,
    pub namespace: String,
    pub pod: String,
    pub containers: Vec<k8s::PodContainerInfo>,
    pub selected: usize,
    pub loading: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct NavBackState {
    pub kind: KindRef,
    pub namespace: Option<String>,
    pub filter_text: String,
    pub table_cursor: usize,
    pub selected_contexts: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct TableRow {
    pub context: String,
    pub row: Row,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortForwardTarget {
    pub bind_addr: String,
    pub local_port: Option<u16>,
    pub remote_port: u16,
}

pub fn parse_port_forward_input(
    input: &str,
    default_remote: Option<u16>,
) -> std::result::Result<PortForwardTarget, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return match default_remote {
            Some(remote_port) => Ok(PortForwardTarget {
                bind_addr: "127.0.0.1".into(),
                local_port: None,
                remote_port,
            }),
            None => Err("Enter a port (e.g. 8080, 8080:80, or 0.0.0.0:8080:80)".into()),
        };
    }

    // Check if input is just a bind IP (e.g. "0.0.0.0") when a default remote port is selected.
    if let Ok(ip) = trimmed
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<std::net::IpAddr>()
    {
        if let Some(remote_port) = default_remote {
            return Ok(PortForwardTarget {
                bind_addr: ip.to_string(),
                local_port: None,
                remote_port,
            });
        }
    }

    // Handle "[ipv6]:local:remote" or "ipv4:local:remote" or "local:remote" or "remote".
    let (bind_addr, rest) = if let Some(after_bracket) = trimmed.strip_prefix('[') {
        let Some((addr, tail)) = after_bracket.split_once("]:") else {
            return Err("Invalid IPv6 bind syntax (use [::1]:8080:80)".into());
        };
        let _: std::net::IpAddr = addr
            .parse()
            .map_err(|_| format!("Invalid IPv6 bind address: {addr}"))?;
        (addr.to_string(), tail)
    } else {
        let parts: Vec<&str> = trimmed.split(':').collect();
        if parts.len() == 3 {
            let _: std::net::IpAddr = parts[0]
                .trim()
                .parse()
                .map_err(|_| format!("Invalid bind address: {}", parts[0]))?;
            (
                parts[0].trim().to_string(),
                &trimmed[parts[0].len() + 1..],
            )
        } else if parts.len() <= 2 {
            ("127.0.0.1".to_string(), trimmed)
        } else {
            return Err("Invalid format (use 8080, 8080:80, or 0.0.0.0:8080:80)".into());
        }
    };

    if let Some((local_s, remote_s)) = rest.split_once(':') {
        let local = if local_s.trim().is_empty() || local_s.trim() == "0" {
            None
        } else {
            let p: u16 = local_s
                .trim()
                .parse()
                .map_err(|_| "Invalid local port".to_string())?;
            Some(p)
        };
        let remote: u16 = if remote_s.trim().is_empty() {
            default_remote.ok_or_else(|| "Invalid remote port".to_string())?
        } else {
            remote_s
                .trim()
                .parse()
                .map_err(|_| "Invalid remote port".to_string())?
        };
        if remote == 0 {
            return Err("Remote port must be > 0".into());
        }
        Ok(PortForwardTarget {
            bind_addr,
            local_port: local,
            remote_port: remote,
        })
    } else {
        let remote: u16 = rest
            .trim()
            .parse()
            .map_err(|_| "Invalid port (use 8080, 8080:80, or 0.0.0.0:8080:80)".to_string())?;
        if remote == 0 {
            return Err("Port must be > 0".into());
        }
        Ok(PortForwardTarget {
            bind_addr,
            local_port: None,
            remote_port: remote,
        })
    }
}

pub fn yaml_lines_for_mode(raw: &[String], mode: YamlViewMode) -> Vec<String> {
    match mode {
        YamlViewMode::Raw | YamlViewMode::ManagedFields => raw.to_vec(),
        YamlViewMode::Decoded => decode_yaml_data_lines(raw),
        YamlViewMode::Interpreted => crate::interpret::interpret_yaml_lines(raw),
    }
}

pub fn copy_to_clipboard(text: &str) {
    use std::io::Write;
    use std::process::{Command, Stdio};
    use std::sync::OnceLock;

    use base64::Engine;
    use parking_lot::Mutex;

    // Keep arboard::Clipboard alive for the process lifetime (required on X11/Wayland).
    static CLIPBOARD: OnceLock<Mutex<Option<arboard::Clipboard>>> = OnceLock::new();
    let mut copied_native = false;
    let guard = CLIPBOARD.get_or_init(|| Mutex::new(arboard::Clipboard::new().ok()));
    if let Some(cb) = guard.lock().as_mut() {
        if cb.set_text(text.to_string()).is_ok() {
            copied_native = true;
        }
    }

    if !copied_native {
        let candidates: &[(&str, &[&str])] = if cfg!(target_os = "macos") {
            &[("pbcopy", &[])]
        } else {
            &[
                ("wl-copy", &[]),
                ("xclip", &["-selection", "clipboard"]),
                ("xsel", &["--clipboard", "--input"]),
            ]
        };
        for (bin, args) in candidates {
            if let Ok(mut child) = Command::new(bin)
                .args(*args)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
            {
                if let Some(mut stdin) = child.stdin.take() {
                    let _ = stdin.write_all(text.as_bytes());
                }
                if child.wait().is_ok_and(|s| s.success()) {
                    break;
                }
            }
        }
    }

    // Also emit OSC 52 (works over SSH / modern terminals even without X11/Wayland).
    let b64 = base64::engine::general_purpose::STANDARD.encode(text.as_bytes());
    let mut stdout = std::io::stdout();
    let _ = write!(stdout, "\x1b]52;c;{b64}\x1b\\");
    let _ = stdout.flush();
}

pub fn decode_yaml_data_lines(raw: &[String]) -> Vec<String> {
    use base64::Engine;

    let mut out = Vec::with_capacity(raw.len());
    let mut in_data = false;
    for line in raw {
        let trimmed = line.trim();
        if !trimmed.is_empty() && !trimmed.starts_with('#') && !line.starts_with(' ') && !line.starts_with('\t') {
            in_data = trimmed == "data:";
            out.push(line.clone());
            continue;
        }
        if in_data {
            if let Some((key_part, val_part)) = line.split_once(':') {
                let raw_val = val_part.trim();
                let unquoted = raw_val
                    .strip_prefix('\'')
                    .and_then(|s| s.strip_suffix('\''))
                    .or_else(|| raw_val.strip_prefix('"').and_then(|s| s.strip_suffix('"')))
                    .unwrap_or(raw_val);
                if !unquoted.is_empty() {
                    if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(unquoted) {
                        let indent: String = line.chars().take_while(|c| *c == ' ' || *c == '\t').collect();
                        match String::from_utf8(bytes) {
                            Ok(text) => {
                                if text.contains('\n') {
                                    out.push(format!("{key_part}: |"));
                                    for sub in text.lines() {
                                        out.push(format!("{indent}  {sub}"));
                                    }
                                } else {
                                    out.push(format!("{key_part}: {text}"));
                                }
                                continue;
                            }
                            Err(e) => {
                                let len = e.into_bytes().len();
                                out.push(format!("{key_part}: <binary: {len} bytes>"));
                                continue;
                            }
                        }
                    }
                }
            }

        }
        out.push(line.clone());
    }
    out
}

fn kind_short_names(kind: &str) -> &'static [&'static str] {
    match kind {
        "Pod" => &["po"],
        "Deployment" => &["deploy"],
        "StatefulSet" => &["sts"],
        "DaemonSet" => &["ds"],
        "ReplicaSet" => &["rs"],
        "CronJob" => &["cj"],
        "Service" => &["svc"],
        "Ingress" => &["ing"],
        "ConfigMap" => &["cm"],
        "PersistentVolumeClaim" => &["pvc"],
        "PersistentVolume" => &["pv"],
        "Node" => &["no"],
        "Namespace" => &["ns"],
        "Event" => &["ev"],
        "HorizontalPodAutoscaler" => &["hpa"],
        "ServiceAccount" => &["sa"],
        "Endpoints" => &["ep"],
        "ResourceQuota" => &["quota"],
        "LimitRange" => &["limits"],
        "CustomResourceDefinition" => &["crd", "crds"],
        "NetworkPolicy" => &["netpol"],
        "PodDisruptionBudget" => &["pdb"],
        "StorageClass" => &["sc"],
        _ => &[],
    }
}

fn matches_palette_query(label: &str, query: &str) -> bool {
    let label_lower = label.to_lowercase();
    let tokens: Vec<String> = query
        .split_whitespace()
        .map(|t| t.trim_end_matches(':').to_lowercase())
        .filter(|t| !t.is_empty())
        .collect();
    if tokens.is_empty() {
        return true;
    }
    if tokens.len() >= 2 {
        if let Some((prefix, rest)) = label_lower.split_once(':') {
            return prefix.contains(&tokens[0])
                && tokens[1..].iter().all(|t| rest.contains(t.as_str()));
        }
    }
    let normalized = label_lower.replace(':', "");
    tokens.iter().all(|t| normalized.contains(t.as_str()))
}

fn apply_context_order(
    contexts: &mut [crate::core::kubeconfig::ContextInfo],
    order: &[String],
) {
    if order.is_empty() {
        return;
    }
    contexts.sort_by_key(|c| {
        order
            .iter()
            .position(|name| name == &c.name)
            .unwrap_or(usize::MAX)
    });
}

#[derive(Debug, Clone)]
pub struct ClusterIssue {
    pub context: String,
    pub issue: Issue,
}

pub const DEBUG_IMAGES: [&str; 4] = [
    "busybox:1.37",
    "nicolaka/netshoot:latest",
    "alpine:3.22",
    "ubuntu:24.04",
];

#[derive(Debug, Clone)]
pub enum PendingExternal {
    Shell {
        context: String,
        namespace: String,
        pod: String,
        container: Option<String>,
    },
    Ssh {
        target: String,
        args: Vec<String>,
    },
    Debug {
        context: String,
        namespace: Option<String>,
        name: String,
        is_node: bool,
        image: String,
        target: Option<String>,
    },
    EditYaml {
        context: String,
        kind: KindRef,
        namespace: Option<String>,
        name: String,
        yaml: String,
    },
    #[cfg(unix)]
    Suspend,
}

#[derive(Debug, Clone)]
pub struct ResourceTarget {
    pub context: String,
    pub kind: KindRef,
    pub namespace: Option<String>,
    pub name: String,
}

#[derive(Debug, Clone)]
pub enum ConfirmKind {
    Delete {
        context: String,
        kind: KindRef,
        namespace: Option<String>,
        name: String,
        is_prod: bool,
    },
    DeleteMany {
        items: Vec<ResourceTarget>,
        is_prod: bool,
    },
    Restart {
        context: String,
        kind: KindRef,
        namespace: Option<String>,
        name: String,
    },
    RestartMany {
        items: Vec<ResourceTarget>,
    },
    Cordon {
        context: String,
        name: String,
        cordon: bool,
    },
    SuspendCronJob {
        context: String,
        namespace: String,
        name: String,
        suspend: bool,
    },
    TriggerCronJob {
        context: String,
        namespace: String,
        name: String,
    },
}

#[derive(Clone, Debug)]
pub enum EventsTarget {
    Resource {
        context: String,
        kind: KindRef,
        namespace: Option<String>,
        name: String,
    },
    Cluster {
        contexts: Vec<String>,
        namespace: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContainerPurpose {
    Logs,
    Shell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PodPurpose {
    Logs,
    Shell,
    Containers,
    Debug,
    PortForward,
}

#[derive(Debug, Clone)]
pub enum Modal {
    None,
    Help {
        scroll: usize,
        filter_active: bool,
        filter_text: String,
    },
    CommandPalette {
        query: String,
        selected: usize,
    },
    NamespacePicker {
        query: String,
        selected: usize,
    },
    YamlViewer {
        context: String,
        kind: KindRef,
        namespace: Option<String>,
        name: String,
        raw_lines: Vec<String>,
        managed_fields_lines: Vec<String>,
        lines: Vec<String>,
        mode: YamlViewMode,
        fullscreen: bool,
        scroll: usize,
        search_active: bool,
        search_text: String,
        search_match: Option<usize>,
        loading: bool,
        error: Option<String>,
    },
    RevisionHistory {
        context: String,
        namespace: String,
        kind: String,
        name: String,
        revisions: Vec<k8s::WorkloadRevision>,
        selected: usize,
        diff_scroll: usize,
        focus_diff: bool,
        show_full: bool,
        loading: bool,
        error: Option<String>,
    },
    DescribeViewer {
        context: String,
        kind: KindRef,
        namespace: Option<String>,
        name: String,
        lines: Vec<String>,
        fullscreen: bool,
        wrap: bool,
        scroll: usize,
        search_active: bool,
        search_text: String,
        search_match: Option<usize>,
        loading: bool,
        error: Option<String>,
    },
    EventsViewer {
        target: EventsTarget,
        lines: Vec<String>,
        fullscreen: bool,
        wrap: bool,
        scroll: usize,
        filter_active: bool,
        filter_text: String,
        search_active: bool,
        search_text: String,
        search_match: Option<usize>,
        loading: bool,
        error: Option<String>,
    },
    LogsViewer {
        context: String,
        namespace: String,
        pod: String,
        container: Option<String>,
        containers: Vec<String>,
        lines: Vec<String>,
        fullscreen: bool,
        scroll: usize,
        follow: bool,
        timestamps: bool,
        wrap: bool,
        filter_active: bool,
        filter_text: String,
        search_active: bool,
        search_text: String,
        search_match: Option<usize>,
        container_picker: Option<usize>,
        generation: u64,
        error: Option<String>,
    },
    Confirm {
        kind: ConfirmKind,
        typed: String,
    },
    ScalePrompt {
        context: String,
        kind: KindRef,
        namespace: Option<String>,
        name: String,
        input: String,
    },
    ResizePrompt {
        context: String,
        namespace: String,
        pod: String,
        containers: Vec<k8s::PodResizeContainer>,
        selected_container: usize,
        active_field: usize,
        preferred_container: Option<String>,
        loading: bool,
    },
    EnvPicker {
        context: String,
        selected: usize,
    },
    ContainerPicker {
        context: String,
        namespace: String,
        pod: String,
        purpose: ContainerPurpose,
        containers: Vec<String>,
        selected: usize,
        loading: bool,
    },
    PodPicker {
        context: String,
        namespace: String,
        workload_kind: String,
        workload_name: String,
        purpose: PodPurpose,
        pods: Vec<k8s::ControlledPodInfo>,
        selected: usize,
        loading: bool,
        error: Option<String>,
    },
    DebugPrompt {
        context: String,
        namespace: Option<String>,
        name: String,
        is_node: bool,
        selected_preset: usize,
        custom_image: String,
        containers: Vec<String>,
        selected_target: usize,
        focus_target: bool,
    },
    SshPrompt {
        context: String,
        node: String,
        addresses: Vec<k8s::NodeAddress>,
        selected: usize,
        custom_target: String,
        user: String,
        extra_args: String,
        focus_field: usize,
        loading: bool,
    },
    PortForwardPrompt {
        context: String,
        namespace: String,
        kind: String,
        name: String,
        input: String,
        ports: Vec<k8s::AvailablePort>,
        ports_loading: bool,
        selected_port: usize,
        active: Vec<ForwardInfo>,
        selected_active: usize,
        focus_active: bool,
    },
}

#[derive(Debug, Clone)]
pub enum PaletteItem {
    Overview,
    Utilization,
    ClusterEvents,
    Kind(KindRef),
    Context(String),
    KubeContext {
        name: String,
        namespace: Option<String>,
    },
    SetClusterEnv,
    ScanIssues,
    ReloadKubeconfig,
    Describe,
    Events,
    Containers,
    Debug,
    ControlledPods,
    RevisionHistory,
    Resize,
    RolloutRestart,
    TriggerCronJob,
    ToggleMouse,
    ToggleWrap,
}

impl PaletteItem {
    pub fn label(&self) -> String {
        match self {
            PaletteItem::Overview => "Go to Overview".into(),
            PaletteItem::Utilization => "View: Resource utilization (CPU / Memory)".into(),
            PaletteItem::ClusterEvents => "View: Cluster events (filterable, wrappable, fullscreen)".into(),
            PaletteItem::Kind(k) => {
                if k.group.is_empty() {
                    format!("Resource: {}", k.kind)
                } else {
                    format!("Resource: {} ({})", k.kind, k.group)
                }
            }
            PaletteItem::Context(c) => format!("Cluster: {c}"),
            PaletteItem::KubeContext { name, namespace } => match namespace {
                Some(ns) => format!("Context: {name} (ns: {ns})"),
                None => format!("Context: {name}"),
            },
            PaletteItem::SetClusterEnv => "Action: Change cluster environment".into(),
            PaletteItem::ScanIssues => "Action: Scan all resources for issues".into(),
            PaletteItem::ReloadKubeconfig => "Action: Reload kubeconfig".into(),
            PaletteItem::Describe => "Action: Describe selected resource".into(),
            PaletteItem::Events => "Action: View events for selected resource".into(),
            PaletteItem::Containers => "Action: View pod containers".into(),
            PaletteItem::Debug => "Action: Debug container (kubectl debug)".into(),
            PaletteItem::ControlledPods => "Action: View controlled pods (Deployment/StatefulSet)".into(),
            PaletteItem::RevisionHistory => "Action: Revision history & diff (Deployment/StatefulSet/DaemonSet)".into(),
            PaletteItem::Resize => "Action: Resize pod container resources (in-place)".into(),
            PaletteItem::RolloutRestart => "Action: Rollout restart (r)".into(),
            PaletteItem::TriggerCronJob => "Action: Trigger CronJob (create manual Job)".into(),
            PaletteItem::ToggleMouse => "Action: Toggle mouse capture (click/resize vs text selection)".into(),
            PaletteItem::ToggleWrap => "Action: Toggle word wrap for tables (w)".into(),
        }
    }

    pub fn search_text(&self) -> String {
        match self {
            PaletteItem::Kind(k) => {
                let shorts = kind_short_names(&k.kind).join(" ");
                if shorts.is_empty() {
                    format!("{} {}", self.label(), k.plural)
                } else {
                    format!("{} {} {}", self.label(), k.plural, shorts)
                }
            }
            _ => self.label(),
        }
    }

    fn exact_kind_match(&self, q: &str) -> bool {
        match self {
            PaletteItem::ClusterEvents => q.eq_ignore_ascii_case("events") || q.eq_ignore_ascii_case("ev"),
            PaletteItem::Kind(k) => {
                k.kind.eq_ignore_ascii_case(q)
                    || k.plural.eq_ignore_ascii_case(q)
                    || kind_short_names(&k.kind)
                        .iter()
                        .any(|s| s.eq_ignore_ascii_case(q))
            }
            _ => false,
        }
    }
}

pub struct App {
    pub state: Arc<AppState>,
    pub tx: UnboundedSender<AppEvent>,
    pub should_quit: bool,
    pub pending_external: Option<PendingExternal>,

    pub contexts: Vec<ContextInfo>,
    pub kube_errors: Vec<String>,
    pub selected_contexts: Vec<String>,
    pub sidebar_cursor: usize,
    pub show_sidebar: bool,
    pub focus: Focus,
    pub screen: Screen,
    pub overview_pane: OverviewPane,
    pub overview_fullscreen: bool,
    pub overview_wrap: bool,
    pub table_wrap: bool,
    pub overview_cluster_cursor: usize,
    pub overview_issue_cursor: usize,

    pub summaries: HashMap<String, std::result::Result<ClusterSummary, String>>,
    pub summary_loading: HashMap<String, bool>,
    pub issues_by_ctx: BTreeMap<String, Vec<Issue>>,
    pub scan_running: bool,

    pub kinds_by_ctx: HashMap<String, Vec<KindRef>>,
    pub active_kind: KindRef,
    pub namespaces: Vec<String>,
    pub active_namespace: Option<String>,
    pub active_label_selector: Option<(String, String)>,
    pub pending_pod_nav: Option<(String, String, String, String)>,
    pub nav_back: Option<NavBackState>,
    pub containers_view: Option<ContainersViewState>,

    pub watch_gen: u64,
    pub watch_handles: Vec<AbortHandle>,
    pub rows_by_ctx: BTreeMap<String, HashMap<String, Row>>,
    pub synced_ctxs: HashMap<String, bool>,
    pub watch_errors: HashMap<String, String>,
    pub table_cursor: usize,
    pub selected_rows: HashSet<(String, String)>,
    pub selection_anchor: Option<usize>,
    pub resource_sort: ResourceSort,

    pub filter_active: bool,
    pub filter_text: String,

    pub log_gen: u64,
    pub log_handle: Option<AbortHandle>,

    pub modal: Modal,
    pub toast: Option<(String, bool, std::time::Instant)>,
    pub tick_count: usize,
    pub cli_context: Option<String>,
    pub cli_kubeconfig: Option<String>,
    pub sidebar_width: u16,
    pub overview_split_pct: u16,
    pub dragging: Option<DragTarget>,
    pub term_size: (u16, u16),
    pub mouse_capture: bool,
    pub utilization_by_ctx: BTreeMap<String, std::result::Result<k8s::ClusterUtilization, String>>,
    pub utilization_loading: HashMap<String, bool>,
    pub utilization_pane: UtilizationPane,
    pub utilization_sort: UtilizationSort,
    pub utilization_node_cursor: usize,
    pub utilization_pod_cursor: usize,
    pub last_utilization_refresh: Option<std::time::Instant>,
}

impl App {
    pub fn new(
        state: Arc<AppState>,
        tx: UnboundedSender<AppEvent>,
        initial_context: Option<String>,
    ) -> Self {
        Self::new_with_cli(state, tx, initial_context, None)
    }

    pub fn new_with_cli(
        state: Arc<AppState>,
        tx: UnboundedSender<AppEvent>,
        cli_context: Option<String>,
        cli_kubeconfig: Option<String>,
    ) -> Self {
        let report = state.report.read().clone();
        let mut contexts = report.contexts;
        apply_context_order(&mut contexts, &state.settings.read().context_order);
        let kube_errors = report.errors;

        let saved_view = state
            .settings
            .read()
            .tui_view
            .clone()
            .filter(|s| s.cli_context == cli_context && s.cli_kubeconfig == cli_kubeconfig);

        let requested_ctx = cli_context.clone();
        let matched_initial = cli_context
            .clone()
            .filter(|c| contexts.iter().any(|x| &x.name == c));
        let initial_ctx = matched_initial
            .clone()
            .or_else(|| contexts.iter().find(|c| c.is_current).map(|c| c.name.clone()))
            .or_else(|| contexts.first().map(|c| c.name.clone()));

        let selected_contexts = initial_ctx.clone().into_iter().collect::<Vec<_>>();
        let screen = Screen::Overview;

        let active_kind = k8s::builtin_kinds().into_iter().next().unwrap();

        let mut app = Self {
            state,
            tx,
            should_quit: false,
            pending_external: None,
            contexts,
            kube_errors,
            selected_contexts,
            sidebar_cursor: 0,
            show_sidebar: true,
            focus: Focus::Main,
            screen,
            overview_pane: OverviewPane::Clusters,
            overview_fullscreen: false,
            overview_wrap: true,
            table_wrap: false,
            overview_cluster_cursor: 0,
            overview_issue_cursor: 0,
            summaries: HashMap::new(),
            summary_loading: HashMap::new(),
            issues_by_ctx: BTreeMap::new(),
            scan_running: false,
            kinds_by_ctx: HashMap::new(),
            active_kind,
            namespaces: Vec::new(),
            active_namespace: None,
            active_label_selector: None,
            pending_pod_nav: None,
            nav_back: None,
            containers_view: None,
            watch_gen: 0,
            watch_handles: Vec::new(),
            rows_by_ctx: BTreeMap::new(),
            synced_ctxs: HashMap::new(),
            watch_errors: HashMap::new(),
            table_cursor: 0,
            selected_rows: HashSet::new(),
            selection_anchor: None,
            resource_sort: ResourceSort::NameAsc,
            filter_active: false,
            filter_text: String::new(),
            log_gen: 0,
            log_handle: None,
            modal: Modal::None,
            toast: None,
            tick_count: 0,
            cli_context,
            cli_kubeconfig,
            sidebar_width: DEFAULT_SIDEBAR_WIDTH,
            overview_split_pct: DEFAULT_OVERVIEW_SPLIT_PCT,
            dragging: None,
            term_size: (120, 40),
            mouse_capture: true,
            utilization_by_ctx: BTreeMap::new(),
            utilization_loading: HashMap::new(),
            utilization_pane: UtilizationPane::Nodes,
            utilization_sort: UtilizationSort::CpuDesc,
            utilization_node_cursor: 0,
            utilization_pod_cursor: 0,
            last_utilization_refresh: None,
        };

        app.probe_all_overview();
        if let Some(saved) = saved_view {
            app.apply_saved_view(saved);
        } else if let Some(ctx) = matched_initial {
            app.open_single_cluster(ctx);
        } else {
            if let Some(req) = requested_ctx {
                app.set_toast(format!("Context '{req}' not found"), true);
            }
            if let Some(ctx) = initial_ctx {
                if let Some(pos) = app.contexts.iter().position(|c| c.name == ctx) {
                    app.sidebar_cursor = pos + 1;
                }
                if app.contexts.len() == 1 {
                    app.open_single_cluster(ctx);
                }
            }
        }
        app
    }

    fn apply_saved_view(&mut self, saved: TuiViewState) {
        self.show_sidebar = saved.show_sidebar;
        if let Some(w) = saved.sidebar_width {
            self.sidebar_width = w.clamp(16, 80);
        }
        if let Some(pct) = saved.overview_split_pct {
            self.overview_split_pct = pct.clamp(20, 80);
        }
        self.overview_pane = match saved.overview_pane.as_str() {
            "issues" => OverviewPane::Issues,
            _ => OverviewPane::Clusters,
        };
        self.resource_sort = match saved.resource_sort.as_str() {
            "age_newest" => ResourceSort::AgeNewestFirst,
            "age_oldest" => ResourceSort::AgeOldestFirst,
            _ => ResourceSort::NameAsc,
        };
        self.filter_text = saved.filter_text;
        self.active_namespace = saved.active_namespace;
        if let Some(kind) = saved.active_kind {
            self.active_kind = kind;
        }

        let valid_contexts: Vec<String> = saved
            .selected_contexts
            .into_iter()
            .filter(|c| self.contexts.iter().any(|x| &x.name == c))
            .collect();
        if !valid_contexts.is_empty() {
            self.selected_contexts = valid_contexts;
        }

        if saved.screen == "utilization" && !self.selected_contexts.is_empty() {
            self.open_utilization();
        } else if saved.screen == "resources" && !self.selected_contexts.is_empty() {
            if let Some(first) = self.selected_contexts.first() {
                if let Some(pos) = self.contexts.iter().position(|c| &c.name == first) {
                    self.sidebar_cursor = pos + 1;
                }
            }
            self.screen = Screen::Resources;
            self.focus = Focus::Main;
            self.refresh_metadata_and_watch();
        } else {
            self.screen = Screen::Overview;
            self.sidebar_cursor = 0;
        }
    }

    pub fn save_view_state(&self) {
        let view = TuiViewState {
            cli_context: self.cli_context.clone(),
            cli_kubeconfig: self.cli_kubeconfig.clone(),
            screen: match self.screen {
                Screen::Overview => "overview".into(),
                Screen::Resources | Screen::Containers => "resources".into(),
                Screen::Utilization => "utilization".into(),
            },
            selected_contexts: self.selected_contexts.clone(),
            active_kind: Some(self.active_kind.clone()),
            active_namespace: self.active_namespace.clone(),
            filter_text: self.filter_text.clone(),
            resource_sort: match self.resource_sort {
                ResourceSort::NameAsc => "name_asc".into(),
                ResourceSort::AgeNewestFirst => "age_newest".into(),
                ResourceSort::AgeOldestFirst => "age_oldest".into(),
            },
            show_sidebar: self.show_sidebar,
            overview_pane: match self.overview_pane {
                OverviewPane::Clusters => "clusters".into(),
                OverviewPane::Issues => "issues".into(),
            },
            sidebar_width: Some(self.sidebar_width),
            overview_split_pct: Some(self.overview_split_pct),
        };
        self.state.settings.write().tui_view = Some(view);
        let _ = self.state.save_settings();
    }

    pub fn set_toast(&mut self, msg: impl Into<String>, is_err: bool) {
        self.toast = Some((msg.into(), is_err, std::time::Instant::now()));
    }

    pub fn context_env(&self, ctx: &str) -> Option<Env> {
        resolve_env(&self.state.settings.read().context_envs, ctx)
    }

    pub fn context_env_choice(&self, ctx: &str) -> EnvChoice {
        self.state
            .settings
            .read()
            .context_envs
            .get(ctx)
            .and_then(|s| EnvChoice::from_setting(s))
            .unwrap_or(EnvChoice::Auto)
    }

    pub fn set_context_env(&mut self, ctx: &str, choice: EnvChoice) {
        {
            let mut settings = self.state.settings.write();
            match choice.as_setting() {
                Some(val) => {
                    settings.context_envs.insert(ctx.to_string(), val.to_string());
                }
                None => {
                    settings.context_envs.remove(ctx);
                }
            }
        }
        if let Err(e) = self.state.save_settings() {
            self.set_toast(format!("Failed to save environment: {e}"), true);
        } else {
            let desc = match self.context_env(ctx) {
                Some(env) if choice == EnvChoice::Auto => format!("Auto ({})", env.tag()),
                None if choice == EnvChoice::Auto => "Auto (None)".into(),
                Some(env) => env.tag().to_string(),
                None => "None".into(),
            };
            self.set_toast(format!("Set '{ctx}' environment to {desc}"), false);
        }
    }

    fn focused_context(&self) -> Option<String> {
        if self.focus == Focus::Sidebar && self.sidebar_cursor > 0 {
            return self
                .contexts
                .get(self.sidebar_cursor - 1)
                .map(|c| c.name.clone());
        }
        if self.screen == Screen::Overview && self.overview_pane == OverviewPane::Clusters {
            return self
                .contexts
                .get(self.overview_cluster_cursor)
                .map(|c| c.name.clone());
        }
        self.selected_contexts
            .first()
            .cloned()
            .or_else(|| self.contexts.first().map(|c| c.name.clone()))
    }

    pub fn open_env_picker(&mut self, ctx: String) {
        let current = self.context_env_choice(&ctx);
        let selected = EnvChoice::ALL
            .iter()
            .position(|&c| c == current)
            .unwrap_or(0);
        self.modal = Modal::EnvPicker {
            context: ctx,
            selected,
        };
    }

    fn move_sidebar_context(&mut self, delta: isize) {
        if self.sidebar_cursor == 0 {
            return;
        }
        let idx = self.sidebar_cursor - 1;
        if let Some(new_idx) = self.move_context_by(idx, delta) {
            self.sidebar_cursor = new_idx + 1;
        }
    }

    fn move_overview_context(&mut self, delta: isize) {
        let idx = self.overview_cluster_cursor;
        if let Some(new_idx) = self.move_context_by(idx, delta) {
            self.overview_cluster_cursor = new_idx;
        }
    }

    fn move_context_by(&mut self, idx: usize, delta: isize) -> Option<usize> {
        let len = self.contexts.len();
        if idx >= len {
            return None;
        }
        let target = idx as isize + delta;
        if target < 0 || target >= len as isize {
            return None;
        }
        let new_idx = target as usize;
        self.contexts.swap(idx, new_idx);
        let order: Vec<String> = self.contexts.iter().map(|c| c.name.clone()).collect();
        self.state.settings.write().context_order = order;
        if let Err(e) = self.state.save_settings() {
            self.set_toast(format!("Failed to save context order: {e}"), true);
        }
        Some(new_idx)
    }

    pub fn probe_all_overview(&mut self) {
        for c in &self.contexts {
            self.summary_loading.insert(c.name.clone(), true);
            k8s::spawn_summary(self.state.clone(), c.name.clone(), self.tx.clone());
            k8s::spawn_issues(self.state.clone(), c.name.clone(), self.tx.clone());
        }
    }

    pub fn open_single_cluster(&mut self, ctx: String) {
        self.selected_contexts = vec![ctx.clone()];
        if let Some(pos) = self.contexts.iter().position(|c| c.name == ctx) {
            self.sidebar_cursor = pos + 1;
        }
        self.screen = Screen::Resources;
        self.focus = Focus::Main;
        self.refresh_metadata_and_watch();
        self.save_view_state();
    }

    pub fn open_context(&mut self, name: String, namespace: Option<String>) {
        self.active_namespace = namespace.clone();
        self.open_single_cluster(name.clone());
        if let Some(ns) = namespace {
            self.set_toast(format!("Switched to context {name} (ns: {ns})"), false);
        }
    }

    pub fn toggle_cluster_multi(&mut self, ctx: String) {
        if let Some(pos) = self.selected_contexts.iter().position(|c| c == &ctx) {
            self.selected_contexts.remove(pos);
        } else {
            self.selected_contexts.push(ctx);
        }
        if self.screen != Screen::Overview {
            self.screen = Screen::Resources;
        }
        self.refresh_metadata_and_watch();
        self.save_view_state();
    }

    pub fn refresh_metadata_and_watch(&mut self) {
        self.namespaces.clear();
        for ctx in &self.selected_contexts {
            k8s::spawn_namespaces(self.state.clone(), ctx.clone(), self.tx.clone());
            if !self.kinds_by_ctx.contains_key(ctx) {
                k8s::spawn_kinds(self.state.clone(), ctx.clone(), self.tx.clone());
            }
        }
        self.restart_watch();
    }

    pub fn restart_watch(&mut self) {
        for h in self.watch_handles.drain(..) {
            h.abort();
        }
        self.watch_gen += 1;
        self.rows_by_ctx.clear();
        self.synced_ctxs.clear();
        self.watch_errors.clear();
        self.table_cursor = 0;

        let generation = self.watch_gen;
        let label_selector = if self.active_kind.kind == "Pod" {
            self.active_label_selector.as_ref().map(|(_, sel)| sel.clone())
        } else {
            None
        };
        for ctx in &self.selected_contexts {
            self.synced_ctxs.insert(ctx.clone(), false);
            let h = k8s::spawn_watch(
                self.state.clone(),
                generation,
                ctx.clone(),
                self.active_kind.clone(),
                self.active_namespace.clone(),
                label_selector.clone(),
                self.tx.clone(),
            );
            self.watch_handles.push(h);
        }
    }

    pub fn all_issues(&self) -> Vec<ClusterIssue> {
        let mut out = Vec::new();
        for (ctx, list) in &self.issues_by_ctx {
            for issue in list {
                out.push(ClusterIssue {
                    context: ctx.clone(),
                    issue: issue.clone(),
                });
            }
        }
        out.sort_by(|a, b| {
            a.issue
                .severity
                .cmp(&b.issue.severity)
                .then_with(|| a.context.cmp(&b.context))
                .then_with(|| a.issue.kind.cmp(&b.issue.kind))
                .then_with(|| a.issue.name.cmp(&b.issue.name))
        });
        out
    }

    pub fn overview_contexts(&self) -> Vec<&ContextInfo> {
        let q = self.filter_text.trim().to_lowercase();
        self.contexts
            .iter()
            .filter(|c| {
                q.is_empty()
                    || c.name.to_lowercase().contains(&q)
                    || self
                        .context_env(&c.name)
                        .is_some_and(|e| e.tag().to_lowercase().contains(&q))
            })
            .collect()
    }

    pub fn filtered_issues(&self) -> Vec<ClusterIssue> {
        let q = self.filter_text.trim().to_lowercase();
        let all = self.all_issues();
        if q.is_empty() {
            return all;
        }
        all.into_iter()
            .filter(|ci| {
                let sev = match ci.issue.severity {
                    crate::core::health::Severity::Error => "err error",
                    crate::core::health::Severity::Warn => "warn warning",
                };
                ci.context.to_lowercase().contains(&q)
                    || ci.issue.kind.to_lowercase().contains(&q)
                    || ci.issue.namespace.as_deref().unwrap_or("").to_lowercase().contains(&q)
                    || ci.issue.name.to_lowercase().contains(&q)
                    || ci.issue.reason.to_lowercase().contains(&q)
                    || sev.contains(&q)
            })
            .collect()
    }

    pub fn filtered_rows(&self) -> Vec<TableRow> {
        let mut all = Vec::new();
        for (ctx, map) in &self.rows_by_ctx {
            if !self.selected_contexts.contains(ctx) {
                continue;
            }
            for row in map.values() {
                all.push(TableRow {
                    context: ctx.clone(),
                    row: row.clone(),
                });
            }
        }

        let q = self.filter_text.trim().to_lowercase();
        if !q.is_empty() {
            let terms: Vec<&str> = q.split_whitespace().collect();
            all.retain(|tr| {
                terms.iter().all(|term| match *term {
                    "status:bad" => matches!(tr.row.health, Health::Error | Health::Warn),
                    "status:error" => tr.row.health == Health::Error,
                    "status:warn" => tr.row.health == Health::Warn,
                    "status:ok" => tr.row.health == Health::Ok,
                    word => {
                        tr.context.to_lowercase().contains(word)
                            || tr.row.name.to_lowercase().contains(word)
                            || tr
                                .row
                                .namespace
                                .as_deref()
                                .unwrap_or("")
                                .to_lowercase()
                                .contains(word)
                            || tr.row.cells.iter().any(|c| c.to_lowercase().contains(word))
                    }
                })
            });
        }

        all.sort_by(|a, b| {
            let primary = match self.resource_sort {
                ResourceSort::NameAsc => std::cmp::Ordering::Equal,
                ResourceSort::AgeNewestFirst => match (&a.row.created, &b.row.created) {
                    (Some(ca), Some(cb)) => cb.cmp(ca),
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                },
                ResourceSort::AgeOldestFirst => match (&a.row.created, &b.row.created) {
                    (Some(ca), Some(cb)) => ca.cmp(cb),
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                },
            };
            primary
                .then_with(|| a.row.name.cmp(&b.row.name))
                .then_with(|| a.context.cmp(&b.context))
                .then_with(|| a.row.namespace.cmp(&b.row.namespace))
        });
        all
    }

    pub fn available_kinds(&self) -> Vec<KindRef> {
        let mut kinds = k8s::builtin_kinds();
        let mut seen: std::collections::HashSet<(String, String)> =
            kinds.iter().map(|k| (k.group.clone(), k.kind.clone())).collect();
        for ctx in &self.selected_contexts {
            if let Some(discovered) = self.kinds_by_ctx.get(ctx) {
                for k in discovered {
                    if seen.insert((k.group.clone(), k.kind.clone())) {
                        kinds.push(k.clone());
                    }
                }
            }

        }
        kinds
    }

    pub fn open_utilization(&mut self) {
        self.screen = Screen::Utilization;
        self.focus = Focus::Main;
        self.refresh_utilization();
    }

    pub fn refresh_utilization(&mut self) {
        self.last_utilization_refresh = Some(std::time::Instant::now());
        let targets: Vec<String> = if self.selected_contexts.is_empty() {
            self.contexts.first().map(|c| vec![c.name.clone()]).unwrap_or_default()
        } else {
            self.selected_contexts.clone()
        };
        for ctx in targets {
            if !self.utilization_by_ctx.contains_key(&ctx) {
                self.utilization_loading.insert(ctx.clone(), true);
            }
            k8s::spawn_utilization(self.state.clone(), ctx, self.tx.clone());
        }
    }

    pub fn maybe_refresh_utilization(&mut self) {
        if self.screen != Screen::Utilization {
            return;
        }
        let due = self
            .last_utilization_refresh
            .is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(10));
        if due {
            self.refresh_utilization();
        }
    }

    pub fn utilization_nodes(&self) -> Vec<(String, k8s::NodeUsageEntry)> {
        let q = self.filter_text.trim().to_lowercase();
        let mut out = Vec::new();
        for ctx in &self.selected_contexts {
            if let Some(Ok(u)) = self.utilization_by_ctx.get(ctx) {
                for n in &u.nodes {
                    if q.is_empty()
                        || n.name.to_lowercase().contains(&q)
                        || ctx.to_lowercase().contains(&q)
                    {
                        out.push((ctx.clone(), n.clone()));
                    }
                }
            }

        }
        out.sort_by(|a, b| match self.utilization_sort {
            UtilizationSort::CpuDesc => b
                .1
                .cpu_used
                .unwrap_or(b.1.cpu_req)
                .total_cmp(&a.1.cpu_used.unwrap_or(a.1.cpu_req)),
            UtilizationSort::MemDesc => b
                .1
                .mem_used
                .unwrap_or(b.1.mem_req)
                .total_cmp(&a.1.mem_used.unwrap_or(a.1.mem_req)),
        });
        out
    }

    pub fn utilization_pods(&self) -> Vec<(String, k8s::PodUsageEntry)> {
        let q = self.filter_text.trim().to_lowercase();
        let mut out = Vec::new();
        for ctx in &self.selected_contexts {
            if let Some(Ok(u)) = self.utilization_by_ctx.get(ctx) {
                for p in &u.pods {
                    if q.is_empty()
                        || p.name.to_lowercase().contains(&q)
                        || p.namespace.to_lowercase().contains(&q)
                        || ctx.to_lowercase().contains(&q)
                        || p.node
                            .as_deref()
                            .is_some_and(|n| n.to_lowercase().contains(&q))
                    {
                        out.push((ctx.clone(), p.clone()));
                    }
                }
            }

        }
        out.sort_by(|a, b| match self.utilization_sort {
            UtilizationSort::CpuDesc => b
                .1
                .cpu_used
                .unwrap_or(b.1.cpu_req)
                .total_cmp(&a.1.cpu_used.unwrap_or(a.1.cpu_req)),
            UtilizationSort::MemDesc => b
                .1
                .mem_used
                .unwrap_or(b.1.mem_req)
                .total_cmp(&a.1.mem_used.unwrap_or(a.1.mem_req)),
        });
        out
    }

    pub fn palette_items(&self, query: &str) -> Vec<PaletteItem> {
        let mut items = Vec::new();
        items.push(PaletteItem::Overview);
        items.push(PaletteItem::Utilization);
        items.push(PaletteItem::ClusterEvents);
        for k in self.available_kinds() {
            items.push(PaletteItem::Kind(k));
        }
        for c in &self.contexts {
            items.push(PaletteItem::Context(c.name.clone()));
            items.push(PaletteItem::KubeContext {
                name: c.name.clone(),
                namespace: c.namespace.clone(),
            });
        }
        items.push(PaletteItem::SetClusterEnv);
        items.push(PaletteItem::ScanIssues);
        items.push(PaletteItem::ReloadKubeconfig);
        items.push(PaletteItem::Describe);
        items.push(PaletteItem::Events);
        items.push(PaletteItem::Containers);
        items.push(PaletteItem::Debug);
        items.push(PaletteItem::ControlledPods);
        items.push(PaletteItem::RevisionHistory);
        items.push(PaletteItem::Resize);
        items.push(PaletteItem::RolloutRestart);
        items.push(PaletteItem::TriggerCronJob);
        items.push(PaletteItem::ToggleMouse);
        items.push(PaletteItem::ToggleWrap);

        let q = query.trim().to_lowercase();
        if !q.is_empty() {
            items.retain(|i| matches_palette_query(&i.search_text(), &q));
            items.sort_by_key(|i| !i.exact_kind_match(&q));
        }
        items
    }

    pub fn filtered_namespaces(&self, query: &str) -> Vec<Option<String>> {
        let mut out = vec![None];
        for ns in &self.namespaces {
            out.push(Some(ns.clone()));
        }
        let q = query.trim().to_lowercase();
        if !q.is_empty() {
            out.retain(|item| match item {
                None => "all namespaces".contains(&q),
                Some(ns) => ns.to_lowercase().contains(&q),
            });
        }
        out
    }

    pub fn handle_event(&mut self, ev: AppEvent) {
        match ev {
            AppEvent::SummaryLoaded { context, result } => {
                self.summary_loading.insert(context.clone(), false);
                self.summaries.insert(context, result);
            }
            AppEvent::UtilizationLoaded { context, result } => {
                self.utilization_loading.insert(context.clone(), false);
                self.utilization_by_ctx.insert(context, result);
            }
            AppEvent::PortForwardStarted(res) => match res {
                Ok(info) => {
                    self.set_toast(
                        format!(
                            "Forwarding localhost:{} -> {}/{}:{}",
                            info.local_port, info.namespace, info.target, info.remote_port
                        ),
                        false,
                    );
                }
                Err(e) => self.set_toast(format!("Port-forward failed: {e}"), true),
            },
            AppEvent::PortsLoaded {
                context,
                namespace,
                kind,
                name,
                result,
            } => {
                if let Modal::PortForwardPrompt {
                    context: mc,
                    namespace: mns,
                    kind: mk,
                    name: mn,
                    ports,
                    ports_loading,
                    selected_port,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mns == namespace && *mk == kind && *mn == name {
                        *ports_loading = false;
                        match result {
                            Ok(list) => {
                                *ports = list;
                                *selected_port = 0;
                            }
                            Err(e) => self.set_toast(format!("Failed to load ports: {e}"), true),
                        }
                    }
                }
            }

            AppEvent::IssuesLoaded { context, result } => {
                if let Ok(list) = result {
                    self.issues_by_ctx.insert(context, list);
                }
            }
            AppEvent::ScanFinished { context, result } => {
                self.scan_running = false;
                match result {
                    Ok(Scan { items, kinds, skipped }) => {
                        let count = items.len();
                        self.issues_by_ctx.insert(context.clone(), items);
                        let skip_note = if skipped.is_empty() {
                            String::new()
                        } else {
                            format!(" ({} skipped)", skipped.len())
                        };
                        self.set_toast(
                            format!("Scanned {kinds} kinds in {context}: {count} issue(s){skip_note}"),
                            false,
                        );
                    }
                    Err(e) => self.set_toast(format!("Scan failed: {e}"), true),
                }
            }
            AppEvent::NamespacesLoaded { result } => {
                if let Ok(mut list) = result {
                    let mut set: std::collections::BTreeSet<String> =
                        self.namespaces.iter().cloned().collect();
                    set.extend(list.drain(..));
                    self.namespaces = set.into_iter().collect();
                }
            }
            AppEvent::KindsLoaded { context, result } => {
                if let Ok(list) = result {
                    self.kinds_by_ctx.insert(context, list);
                }
            }
            AppEvent::Watch(upd) => match upd {
                WatchUpdate::Upsert { generation, context, rows } => {
                    if generation != self.watch_gen {
                        return;
                    }
                    let map = self.rows_by_ctx.entry(context).or_default();
                    for r in rows {
                        map.insert(r.uid.clone(), r);
                    }
                }
                WatchUpdate::Delete { generation, context, uids } => {
                    if generation != self.watch_gen {
                        return;
                    }
                    if let Some(map) = self.rows_by_ctx.get_mut(&context) {
                        for u in uids {
                            map.remove(&u);
                        }
                    }
                }
                WatchUpdate::Synced { generation, context, uids } => {
                    if generation != self.watch_gen {
                        return;
                    }
                    let keep: std::collections::HashSet<String> = uids.into_iter().collect();
                    if let Some(map) = self.rows_by_ctx.get_mut(&context) {
                        map.retain(|uid, _| keep.contains(uid));
                    }
                    self.synced_ctxs.insert(context.clone(), true);
                    self.watch_errors.remove(&context);
                }
                WatchUpdate::Error { generation, context, message } => {
                    if generation != self.watch_gen {
                        return;
                    }
                    self.watch_errors.insert(context, message);
                }
            },
            AppEvent::YamlLoaded {
                context,
                name,
                namespace,
                kind,
                result,
            } => {
                if let Modal::YamlViewer {
                    context: mc,
                    name: mn,
                    namespace: mns,
                    kind: mk,
                    raw_lines,
                    managed_fields_lines,
                    lines,
                    mode,
                    loading,
                    error,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mn == name && *mns == namespace && mk.kind == kind.kind {
                        *loading = false;
                        match result {
                            Ok((yaml, mf)) => {
                                *raw_lines = yaml.lines().map(ToString::to_string).collect();
                                *managed_fields_lines = mf;
                                *lines = if *mode == YamlViewMode::ManagedFields {
                                    managed_fields_lines.clone()
                                } else {
                                    yaml_lines_for_mode(raw_lines, *mode)
                                };
                                *error = None;
                            }
                            Err(e) => *error = Some(e),
                        }
                    }
                }
            }
            AppEvent::RevisionsLoaded {
                context,
                namespace,
                kind,
                name,
                result,
            } => {
                if let Modal::RevisionHistory {
                    context: mc,
                    namespace: mns,
                    kind: mk,
                    name: mn,
                    revisions,
                    selected,
                    diff_scroll,
                    loading,
                    error,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mns == namespace && *mk == kind && *mn == name {
                        *loading = false;
                        match result {
                            Ok(list) => {
                                *revisions = list;
                                *selected = 0;
                                *diff_scroll = 0;
                                *error = None;
                            }
                            Err(e) => *error = Some(e),
                        }
                    }
                }
            }
            AppEvent::DescribeLoaded {
                context,
                name,
                namespace,
                kind,
                result,
            } => {
                if let Modal::DescribeViewer {
                    context: mc,
                    name: mn,
                    namespace: mns,
                    kind: mk,
                    lines,
                    loading,
                    error,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mn == name && *mns == namespace && mk.kind == kind.kind {
                        *loading = false;
                        match result {
                            Ok(text) => {
                                *lines = text.lines().map(sanitize_log_line).collect();
                                *error = None;
                            }
                            Err(e) => *error = Some(e),
                        }
                    }
                }
            }
            AppEvent::ResourceEventsLoaded {
                context,
                kind,
                namespace,
                name,
                result,
            } => {
                if let Modal::EventsViewer {
                    target:
                        EventsTarget::Resource {
                            context: mc,
                            kind: mk,
                            namespace: mns,
                            name: mn,
                        },
                    lines,
                    loading,
                    error,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && mk.kind == kind.kind && *mns == namespace && *mn == name {
                        *loading = false;
                        match result {
                            Ok(ev_lines) => {
                                *lines = ev_lines;
                                *error = None;
                            }
                            Err(e) => *error = Some(e),
                        }
                    }
                }
            }
            AppEvent::ClusterEventsLoaded { result } => {
                if let Modal::EventsViewer {
                    target: EventsTarget::Cluster { .. },
                    lines,
                    loading,
                    error,
                    ..
                } = &mut self.modal
                {
                    *loading = false;
                    match result {
                        Ok(ev_lines) => {
                            *lines = ev_lines;
                            *error = None;
                        }
                        Err(e) => *error = Some(e),
                    }
                }
            }
            AppEvent::ContainersLoaded {
                context,
                namespace,
                pod,
                containers,
                running_containers,
            } => {
                let mut launch: Option<(ContainerPurpose, String, String, String, Option<String>, Vec<String>)> = None;
                if let Modal::ContainerPicker {
                    context: mc,
                    namespace: mns,
                    pod: mp,
                    purpose,
                    containers: mc_list,
                    loading,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mns == namespace && *mp == pod {
                        if running_containers.len() == 1 {
                            let chosen = running_containers.first().cloned();
                            let list = if matches!(purpose, ContainerPurpose::Shell) {
                                running_containers.clone()
                            } else {
                                containers.clone()
                            };
                            launch = Some((*purpose, context.clone(), namespace.clone(), pod.clone(), chosen, list));
                        } else if containers.len() <= 1 {
                            let chosen = containers.first().cloned();
                            launch = Some((*purpose, context.clone(), namespace.clone(), pod.clone(), chosen, containers.clone()));
                        } else {
                            *mc_list = if matches!(purpose, ContainerPurpose::Shell) && !running_containers.is_empty() {
                                running_containers.clone()
                            } else {
                                containers.clone()
                            };
                            *loading = false;
                        }
                    }
                }
                if let Some((purpose, ctx, ns, p, chosen, all)) = launch {
                    self.launch_container_purpose(purpose, ctx, ns, p, chosen, all);
                    return;
                }
                if let Modal::DebugPrompt {
                    context: mc,
                    namespace: Some(mns),
                    name: mn,
                    containers: mc_list,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mns == namespace && *mn == pod {
                        *mc_list = containers;
                        return;
                    }
                }
                let mut need_restart = false;
                if let Modal::LogsViewer {
                    context: mc,
                    namespace: mns,
                    pod: mp,
                    containers: mc_list,
                    container,
                    error,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mns == namespace && *mp == pod {
                        *mc_list = containers;
                        if container.is_none() {
                            *container = running_containers.first().or_else(|| mc_list.first()).cloned();
                            if mc_list.len() > 1 || error.is_some() {
                                *error = None;
                                need_restart = true;
                            }
                        }
                    }
                }
                if need_restart {
                    self.restart_logs_stream();
                }
            }
            AppEvent::PodResizeLoaded {
                context,
                namespace,
                pod,
                result,
            } => {
                let mut close_err: Option<String> = None;
                if let Modal::ResizePrompt {
                    context: mc,
                    namespace: mns,
                    pod: mp,
                    containers,
                    selected_container,
                    preferred_container,
                    loading,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mns == namespace && *mp == pod {
                        *loading = false;
                        match result {
                            Ok(list) if !list.is_empty() => {
                                if let Some(pref) = preferred_container.as_deref() {
                                    if let Some(idx) = list.iter().position(|c| c.name == pref) {
                                        *selected_container = idx;
                                    }
                                }
                                *containers = list;
                            }
                            Ok(_) => close_err = Some(format!("No containers found in Pod {pod}")),
                            Err(e) => close_err = Some(e),
                        }
                    }
                }
                if let Some(err) = close_err {
                    self.modal = Modal::None;
                    self.set_toast(err, true);
                }
            }
            AppEvent::PodContainersLoaded {
                context,
                namespace,
                pod,
                result,
            } => {
                if let Some(cv) = &mut self.containers_view {
                    if cv.context == context && cv.namespace == namespace && cv.pod == pod {
                        cv.loading = false;
                        match result {
                            Ok(list) => {
                                cv.containers = list;
                                cv.error = None;
                            }
                            Err(e) => cv.error = Some(e),
                        }
                    }
                }
            }
            AppEvent::NodeAddressesLoaded {
                context,
                node,
                result,
            } => {
                if let Modal::SshPrompt {
                    context: mc,
                    node: mn,
                    addresses,
                    selected,
                    loading,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mn == node {
                        *loading = false;
                        if let Ok(mut loaded) = result {
                            if !loaded.iter().any(|a| a.address == node) {
                                loaded.push(k8s::NodeAddress {
                                    kind: "Node name".into(),
                                    address: node,
                                });
                            }
                            if !loaded.is_empty() {
                                let prev = addresses.get(*selected).map(|a| a.address.clone());
                                *addresses = loaded;
                                if let Some(prev_addr) = prev {
                                    if let Some(pos) = addresses.iter().position(|a| a.address == prev_addr) {
                                        *selected = pos;
                                    } else {
                                        *selected = (*selected).min(addresses.len().saturating_sub(1));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            AppEvent::WorkloadPodsLoaded {
                context,
                namespace,
                kind,
                name,
                result,
            } => {
                if let Modal::PodPicker {
                    context: mc,
                    namespace: mns,
                    workload_kind: mk,
                    workload_name: mn,
                    pods,
                    selected,
                    loading,
                    error,
                    ..
                } = &mut self.modal
                {
                    if *mc == context && *mns == namespace && *mk == kind && *mn == name {
                        *loading = false;
                        match result {
                            Ok(data) => {
                                if data.pods.is_empty() {
                                    *pods = Vec::new();
                                    *error = Some(format!("No controlled pods found for {kind}/{name}"));
                                } else {
                                    *pods = data.pods;
                                    *selected = 0;
                                    *error = None;
                                }
                            }
                            Err(e) => *error = Some(e),
                        }
                    }
                } else if self
                    .pending_pod_nav
                    .as_ref()
                    .is_some_and(|(c, ns, k, n)| *c == context && *ns == namespace && *k == kind && *n == name)
                {
                    self.pending_pod_nav = None;
                    match result {
                        Ok(data) => {
                            self.nav_back = Some(NavBackState {
                                kind: self.active_kind.clone(),
                                namespace: self.active_namespace.clone(),
                                filter_text: self.filter_text.clone(),
                                table_cursor: self.table_cursor,
                                selected_contexts: self.selected_contexts.clone(),
                            });
                            if let Some(pod_kind) = self.available_kinds().into_iter().find(|k| k.kind == "Pod") {
                                self.active_kind = pod_kind;
                            }
                            self.active_namespace = Some(namespace);
                            self.active_label_selector = Some((format!("{kind}/{name}"), data.selector));
                            self.filter_text.clear();
                            self.open_single_cluster(context);
                        }
                        Err(e) => {
                            self.set_toast(format!("Failed to load pods for {kind}/{name}: {e}"), true);
                        }
                    }
                }
            }
            AppEvent::LogLine { generation, line } => {
                if let Modal::LogsViewer {
                    generation: mg,
                    lines,
                    scroll,
                    follow,
                    ..
                } = &mut self.modal
                {
                    if *mg == generation {
                        lines.push(sanitize_log_line(&line));
                        if lines.len() > 5000 {
                            lines.drain(..lines.len() - 5000);
                        }
                        if *follow {
                            *scroll = lines.len().saturating_sub(1);
                        }
                    }
                }
            }

            AppEvent::LogError { generation, message } => {
                if let Modal::LogsViewer {
                    generation: mg,
                    error,
                    ..
                } = &mut self.modal
                {
                    if *mg == generation {
                        *error = Some(message);
                    }
                }
            }

            AppEvent::ActionDone { message, refresh_yaml } => match message {
                Ok(msg) => {
                    self.set_toast(msg, false);
                    if refresh_yaml {
                        if let Modal::YamlViewer {
                            context,
                            kind,
                            namespace,
                            name,
                            loading,
                            ..
                        } = &mut self.modal
                        {
                            *loading = true;
                            k8s::spawn_yaml(
                                self.state.clone(),
                                context.clone(),
                                kind.clone(),
                                namespace.clone(),
                                name.clone(),
                                self.tx.clone(),
                            );
                        }
                    }
                }
                Err(e) => self.set_toast(e, true),
            },
        }
    }

    pub fn handle_mouse(&mut self, mouse: MouseEvent) {
        if !matches!(self.modal, Modal::None) {
            return;
        }
        let (term_w, term_h) = self.term_size;
        let body_top: u16 = 3;
        let body_bottom = term_h.saturating_sub(2);
        let body_h = body_bottom.saturating_sub(body_top).max(1);
        let max_sidebar = term_w.saturating_sub(20).max(16);

        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                if mouse.row < body_top || mouse.row >= body_bottom {
                    return;
                }
                if self.show_sidebar {
                    let border_x = self.sidebar_width.clamp(16, max_sidebar);
                    if mouse.column >= border_x.saturating_sub(1) && mouse.column <= border_x + 1 {
                        self.dragging = Some(DragTarget::Sidebar);
                        return;
                    }
                    if mouse.column < border_x.saturating_sub(1) {
                        self.focus = Focus::Sidebar;
                        return;
                    }
                }
                self.focus = Focus::Main;
                if self.screen == Screen::Overview {
                    let split_y = body_top
                        + ((body_h as u32 * self.overview_split_pct as u32) / 100) as u16;
                    if mouse.row >= split_y.saturating_sub(1) && mouse.row <= split_y + 1 {
                        self.dragging = Some(DragTarget::OverviewSplit);
                    } else if mouse.row < split_y.saturating_sub(1) {
                        self.overview_pane = OverviewPane::Clusters;
                    } else {
                        self.overview_pane = OverviewPane::Issues;
                    }
                } else if self.screen == Screen::Utilization {
                    let split_y = body_top + ((body_h as u32 * 40) / 100) as u16;
                    if mouse.row < split_y {
                        self.utilization_pane = UtilizationPane::Nodes;
                    } else {
                        self.utilization_pane = UtilizationPane::Pods;
                    }
                }
            }

            MouseEventKind::Drag(MouseButton::Left) => match self.dragging {
                Some(DragTarget::Sidebar) => {
                    self.sidebar_width = mouse.column.saturating_add(1).clamp(16, max_sidebar);
                }
                Some(DragTarget::OverviewSplit) => {
                    let rel_y = mouse.row.saturating_sub(body_top);
                    let pct = ((rel_y as u32 * 100) / body_h as u32).clamp(20, 80) as u16;
                    self.overview_split_pct = pct;
                }
                None => {}
            },
            MouseEventKind::Up(MouseButton::Left) => {
                if self.dragging.take().is_some() {
                    self.save_view_state();
                }
            }
            _ => {}
        }
    }

    pub fn handle_key(&mut self, key: KeyEvent) {
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            self.save_view_state();
            self.should_quit = true;
            return;
        }
        #[cfg(unix)]
        if key.code == KeyCode::Char('z') && key.modifiers.contains(KeyModifiers::CONTROL) {
            self.pending_external = Some(PendingExternal::Suspend);
            return;
        }

        if !matches!(self.modal, Modal::None) {
            self.handle_modal_key(key);
            return;
        }

        if self.filter_active {
            match key.code {
                KeyCode::Esc => {
                    self.filter_active = false;
                    self.save_view_state();
                }
                KeyCode::Enter => {
                    self.filter_active = false;
                    self.save_view_state();
                }
                KeyCode::Backspace => {
                    self.filter_text.pop();
                    self.table_cursor = 0;
                    self.utilization_node_cursor = 0;
                    self.utilization_pod_cursor = 0;
                    self.overview_cluster_cursor = 0;
                    self.overview_issue_cursor = 0;
                }
                KeyCode::Char(ch) => {
                    self.filter_text.push(ch);
                    self.table_cursor = 0;
                    self.utilization_node_cursor = 0;
                    self.utilization_pod_cursor = 0;
                    self.overview_cluster_cursor = 0;
                    self.overview_issue_cursor = 0;
                }
                _ => {}
            }
            return;
        }

        // Global shortcuts
        match key.code {
            KeyCode::Char('q') => {
                self.save_view_state();
                self.should_quit = true;
                return;
            }
            KeyCode::Char('?') => {
                self.modal = Modal::Help {
                    scroll: 0,
                    filter_active: false,
                    filter_text: String::new(),
                };
                return;
            }
            KeyCode::Char('b') => {
                self.show_sidebar = !self.show_sidebar;
                if !self.show_sidebar {
                    self.focus = Focus::Main;
                }
                self.save_view_state();
                return;
            }
            KeyCode::Tab => {
                if self.show_sidebar {
                    self.focus = match self.focus {
                        Focus::Sidebar => Focus::Main,
                        Focus::Main => Focus::Sidebar,
                    };
                }
                return;
            }
            KeyCode::Char(':') => {
                self.modal = Modal::CommandPalette {
                    query: String::new(),
                    selected: 0,
                };
                return;
            }
            KeyCode::Char('k') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                self.modal = Modal::CommandPalette {
                    query: String::new(),
                    selected: 0,
                };
                return;
            }
            KeyCode::Char('0') => {
                self.sidebar_cursor = 0;
                self.screen = Screen::Overview;
                self.focus = Focus::Main;
                return;
            }
            KeyCode::Char(c @ '1'..='9') => {
                let idx = (c as usize) - ('1' as usize);
                if let Some((name, ns)) = self
                    .contexts
                    .get(idx)
                    .map(|x| (x.name.clone(), x.namespace.clone()))
                {
                    self.open_context(name, ns);
                }
                return;
            }
            KeyCode::Char('u') => {
                self.open_utilization();
                return;
            }
            KeyCode::Char('M') => {
                self.mouse_capture = !self.mouse_capture;
                let msg = if self.mouse_capture {
                    "Mouse capture ON (hold Shift to select text)"
                } else {
                    "Mouse capture OFF (text selectable)"
                };
                self.set_toast(msg, false);
                return;
            }
            KeyCode::Char('R') | KeyCode::F(5) => {
                let report = self.state.reload();
                let mut contexts = report.contexts;
                apply_context_order(&mut contexts, &self.state.settings.read().context_order);
                self.contexts = contexts;
                self.kube_errors = report.errors;
                self.probe_all_overview();
                if self.screen == Screen::Resources {
                    self.refresh_metadata_and_watch();
                } else if self.screen == Screen::Containers {
                    if let Some(cv) = &mut self.containers_view {
                        cv.loading = true;
                        k8s::spawn_pod_containers(
                            self.state.clone(),
                            cv.context.clone(),
                            cv.namespace.clone(),
                            cv.pod.clone(),
                            self.tx.clone(),
                        );
                    }
                }
                self.set_toast("Reloaded kubeconfig & refreshed credentials", false);
                return;
            }
            _ => {}
        }

        if self.focus == Focus::Sidebar {
            self.handle_sidebar_key(key);
            return;
        }

        match self.screen {
            Screen::Overview => self.handle_overview_key(key),
            Screen::Resources => self.handle_resources_key(key),
            Screen::Utilization => self.handle_utilization_key(key),
            Screen::Containers => self.handle_containers_key(key),
        }
    }

    fn handle_containers_key(&mut self, key: KeyEvent) {
        let Some(cv) = &mut self.containers_view else {
            self.screen = Screen::Resources;
            return;
        };
        let mut open_logs: Option<(String, String, String, String, Vec<String>)> = None;
        let mut open_shell: Option<(String, String, String, String)> = None;
        let mut open_debug: Option<(String, String, String, Vec<String>, usize)> = None;
        let mut open_pf: Option<(String, String, String)> = None;
        let mut open_resize: Option<(String, String, String, String)> = None;
        match key.code {
            KeyCode::Esc | KeyCode::Backspace => {
                self.containers_view = None;
                self.screen = Screen::Resources;
                return;
            }
            KeyCode::Left | KeyCode::Char('h') => {
                if self.show_sidebar {
                    self.focus = Focus::Sidebar;
                }
            }
            KeyCode::Up | KeyCode::Char('k') if !cv.loading && !cv.containers.is_empty() => {
                cv.selected = cv.selected.saturating_sub(1);
            }
            KeyCode::Down | KeyCode::Char('j') if !cv.loading && !cv.containers.is_empty() => {
                if cv.selected + 1 < cv.containers.len() {
                    cv.selected += 1;
                }
            }
            KeyCode::PageUp if !cv.loading && !cv.containers.is_empty() => {
                cv.selected = cv.selected.saturating_sub(15);
            }
            KeyCode::PageDown if !cv.loading && !cv.containers.is_empty() => {
                cv.selected = (cv.selected + 15).min(cv.containers.len() - 1);
            }
            KeyCode::Char('g') if !cv.loading && !cv.containers.is_empty() => {
                cv.selected = 0;
            }
            KeyCode::Char('G') if !cv.loading && !cv.containers.is_empty() => {
                cv.selected = cv.containers.len() - 1;
            }
            KeyCode::Char('l') | KeyCode::Enter if !cv.loading && !cv.containers.is_empty() => {
                if let Some(c) = cv.containers.get(cv.selected) {
                    let all_names = cv.containers.iter().map(|x| x.name.clone()).collect();
                    open_logs = Some((
                        cv.context.clone(),
                        cv.namespace.clone(),
                        cv.pod.clone(),
                        c.name.clone(),
                        all_names,
                    ));
                }
            }
            KeyCode::Char('s') if !cv.loading && !cv.containers.is_empty() => {
                if let Some(c) = cv.containers.get(cv.selected) {
                    open_shell = Some((
                        cv.context.clone(),
                        cv.namespace.clone(),
                        cv.pod.clone(),
                        c.name.clone(),
                    ));
                }
            }
            KeyCode::Char('d') | KeyCode::Char('X') if !cv.loading && !cv.containers.is_empty() => {
                let all_names = cv.containers.iter().map(|x| x.name.clone()).collect();
                open_debug = Some((
                    cv.context.clone(),
                    cv.namespace.clone(),
                    cv.pod.clone(),
                    all_names,
                    cv.selected + 1,
                ));
            }
            KeyCode::Char('F') => {
                open_pf = Some((cv.context.clone(), cv.namespace.clone(), cv.pod.clone()));
            }
            KeyCode::Char('e') if !cv.loading && !cv.containers.is_empty() => {
                if let Some(c) = cv.containers.get(cv.selected) {
                    open_resize = Some((cv.context.clone(), cv.namespace.clone(), cv.pod.clone(), c.name.clone()));
                }
            }
            KeyCode::Char('w') => {
                self.table_wrap = !self.table_wrap;
                return;
            }
            KeyCode::Char('r') => {
                cv.loading = true;
                k8s::spawn_pod_containers(
                    self.state.clone(),
                    cv.context.clone(),
                    cv.namespace.clone(),
                    cv.pod.clone(),
                    self.tx.clone(),
                );
            }
            _ => {}
        }
        if let Some((ctx, ns, p, chosen, all)) = open_logs {
            self.open_logs_viewer_with_containers(ctx, ns, p, Some(chosen), all);
        } else if let Some((ctx, ns, p, chosen)) = open_shell {
            self.pending_external = Some(PendingExternal::Shell {
                context: ctx,
                namespace: ns,
                pod: p,
                container: Some(chosen),
            });
        } else if let Some((ctx, ns, p, all, target_idx)) = open_debug {
            self.modal = Modal::DebugPrompt {
                context: ctx,
                namespace: Some(ns),
                name: p,
                is_node: false,
                selected_preset: 0,
                custom_image: String::new(),
                containers: all,
                selected_target: target_idx,
                focus_target: false,
            };
        } else if let Some((ctx, ns, p)) = open_pf {
            self.open_port_forward_prompt(ctx, ns, "Pod".into(), p);
        } else if let Some((ctx, ns, p, cname)) = open_resize {
            self.open_resize_prompt(ctx, ns, p, Some(cname));
        }
    }

    fn handle_utilization_key(&mut self, key: KeyEvent) {
        match key.code {
            KeyCode::Left | KeyCode::Char('h') => {
                if self.show_sidebar {
                    self.focus = Focus::Sidebar;
                }
            }
            KeyCode::Esc => {
                if !self.filter_text.is_empty() {
                    self.filter_text.clear();
                    self.utilization_node_cursor = 0;
                    self.utilization_pod_cursor = 0;
                    self.save_view_state();
                } else {
                    self.screen = Screen::Overview;
                }
            }
            KeyCode::Char('/') => {
                self.filter_active = true;
            }
            KeyCode::Char('o') | KeyCode::BackTab => {
                self.utilization_pane = match self.utilization_pane {
                    UtilizationPane::Nodes => UtilizationPane::Pods,
                    UtilizationPane::Pods => UtilizationPane::Nodes,
                };
            }
            KeyCode::Char('c') => {
                self.utilization_sort = UtilizationSort::CpuDesc;
                self.utilization_node_cursor = 0;
                self.utilization_pod_cursor = 0;
                self.set_toast("Sorted utilization by CPU", false);
            }
            KeyCode::Char('m') => {
                self.utilization_sort = UtilizationSort::MemDesc;
                self.utilization_node_cursor = 0;
                self.utilization_pod_cursor = 0;
                self.set_toast("Sorted utilization by Memory", false);
            }
            KeyCode::Char('r') => {
                self.refresh_utilization();
                self.set_toast("Refreshing utilization metrics...", false);
            }
            KeyCode::Char('w') => {
                self.table_wrap = !self.table_wrap;
            }
            KeyCode::Up | KeyCode::Char('k') => match self.utilization_pane {
                UtilizationPane::Nodes => {
                    self.utilization_node_cursor = self.utilization_node_cursor.saturating_sub(1);
                }
                UtilizationPane::Pods => {
                    self.utilization_pod_cursor = self.utilization_pod_cursor.saturating_sub(1);
                }
            },
            KeyCode::Down | KeyCode::Char('j') => match self.utilization_pane {
                UtilizationPane::Nodes => {
                    let len = self.utilization_nodes().len();
                    if self.utilization_node_cursor + 1 < len {
                        self.utilization_node_cursor += 1;
                    }
                }
                UtilizationPane::Pods => {
                    let len = self.utilization_pods().len();
                    if self.utilization_pod_cursor + 1 < len {
                        self.utilization_pod_cursor += 1;
                    }
                }
            }
,
            KeyCode::Char('g') => match self.utilization_pane {
                UtilizationPane::Nodes => self.utilization_node_cursor = 0,
                UtilizationPane::Pods => self.utilization_pod_cursor = 0,
            },
            KeyCode::PageUp => match self.utilization_pane {
                UtilizationPane::Nodes => {
                    self.utilization_node_cursor = self.utilization_node_cursor.saturating_sub(15);
                }
                UtilizationPane::Pods => {
                    self.utilization_pod_cursor = self.utilization_pod_cursor.saturating_sub(15);
                }
            },
            KeyCode::PageDown => match self.utilization_pane {
                UtilizationPane::Nodes => {
                    let len = self.utilization_nodes().len();
                    if len > 0 {
                        self.utilization_node_cursor = (self.utilization_node_cursor + 15).min(len - 1);
                    }
                }
                UtilizationPane::Pods => {
                    let len = self.utilization_pods().len();
                    if len > 0 {
                        self.utilization_pod_cursor = (self.utilization_pod_cursor + 15).min(len - 1);
                    }
                }
            },
            KeyCode::Char('G') => match self.utilization_pane {
                UtilizationPane::Nodes => {
                    self.utilization_node_cursor = self.utilization_nodes().len().saturating_sub(1);
                }
                UtilizationPane::Pods => {
                    self.utilization_pod_cursor = self.utilization_pods().len().saturating_sub(1);
                }
            },
            KeyCode::Char('s') => {
                if self.utilization_pane == UtilizationPane::Nodes {
                    if let Some((ctx, node)) = self.utilization_nodes().get(self.utilization_node_cursor).cloned() {
                        self.open_ssh_prompt(ctx, node.name, None);
                    }
                }
            }
            KeyCode::Enter => {
                if self.utilization_pane == UtilizationPane::Pods {
                    if let Some((ctx, pod)) = self.utilization_pods().get(self.utilization_pod_cursor) {
                        if let Some(k) = self.available_kinds().into_iter().find(|k| k.kind == "Pod") {
                            self.active_kind = k;
                        }
                        self.active_label_selector = None;
                        self.active_namespace = Some(pod.namespace.clone());
                        self.filter_text = pod.name.clone();
                        self.open_single_cluster(ctx.clone());
                    }
                }
            }

            _ => {}
        }
    }

    fn handle_sidebar_key(&mut self, key: KeyEvent) {
        let total = 1 + self.contexts.len();
        match key.code {
            KeyCode::Up | KeyCode::Char('k') => {
                if key.modifiers.contains(KeyModifiers::SHIFT) {
                    self.move_sidebar_context(-1);
                } else {
                    self.sidebar_cursor = self.sidebar_cursor.saturating_sub(1);
                }
            }
            KeyCode::Down | KeyCode::Char('j') => {
                if key.modifiers.contains(KeyModifiers::SHIFT) {
                    self.move_sidebar_context(1);
                } else if self.sidebar_cursor + 1 < total {
                    self.sidebar_cursor += 1;
                }
            }
            KeyCode::PageUp => {
                self.sidebar_cursor = self.sidebar_cursor.saturating_sub(10);
            }
            KeyCode::PageDown => {
                if total > 0 {
                    self.sidebar_cursor = (self.sidebar_cursor + 10).min(total - 1);
                }
            }
            KeyCode::Char('K') => {
                self.move_sidebar_context(-1);
            }
            KeyCode::Char('J') => {
                self.move_sidebar_context(1);
            }
            KeyCode::Enter => {
                if self.sidebar_cursor == 0 {
                    self.screen = Screen::Overview;
                    self.focus = Focus::Main;
                } else if let Some((name, ns)) = self
                    .contexts
                    .get(self.sidebar_cursor - 1)
                    .map(|c| (c.name.clone(), c.namespace.clone()))
                {
                    self.open_context(name, ns);
                }
            }
            KeyCode::Char(' ') | KeyCode::Char('m') => {
                if self.sidebar_cursor > 0 {
                    if let Some(ctx) = self.contexts.get(self.sidebar_cursor - 1).map(|c| c.name.clone()) {
                        self.toggle_cluster_multi(ctx);
                    }
                }
            }

            KeyCode::Char('e') => {
                if self.sidebar_cursor > 0 {
                    if let Some(ctx) = self.contexts.get(self.sidebar_cursor - 1).map(|c| c.name.clone()) {
                        self.open_env_picker(ctx);
                    }
                }
            }

            KeyCode::Right | KeyCode::Char('l') => {
                self.focus = Focus::Main;
            }
            _ => {}
        }
    }

    fn handle_overview_key(&mut self, key: KeyEvent) {
        let ctx_names: Vec<String> = self.overview_contexts().into_iter().map(|c| c.name.clone()).collect();
        let issues = self.filtered_issues();
        if self.overview_cluster_cursor >= ctx_names.len() && !ctx_names.is_empty() {
            self.overview_cluster_cursor = ctx_names.len() - 1;
        }
        if self.overview_issue_cursor >= issues.len() && !issues.is_empty() {
            self.overview_issue_cursor = issues.len() - 1;
        }
        match key.code {
            KeyCode::Esc if !self.filter_text.is_empty() => {
                self.filter_text.clear();
                self.overview_cluster_cursor = 0;
                self.overview_issue_cursor = 0;
            }
            KeyCode::Char('/') => {
                self.filter_active = true;
            }
            KeyCode::Char('f') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                self.filter_active = true;
            }
            KeyCode::Left | KeyCode::Char('h') => {
                if self.show_sidebar {
                    self.focus = Focus::Sidebar;
                }
            }
            KeyCode::Char('o') | KeyCode::BackTab => {
                self.overview_pane = match self.overview_pane {
                    OverviewPane::Clusters => OverviewPane::Issues,
                    OverviewPane::Issues => OverviewPane::Clusters,
                };
            }
            KeyCode::Up | KeyCode::Char('k') => match self.overview_pane {
                OverviewPane::Clusters => {
                    if key.modifiers.contains(KeyModifiers::SHIFT) {
                        self.move_overview_context(-1);
                    } else {
                        self.overview_cluster_cursor = self.overview_cluster_cursor.saturating_sub(1);
                    }
                }
                OverviewPane::Issues => {
                    self.overview_issue_cursor = self.overview_issue_cursor.saturating_sub(1);
                }
            },
            KeyCode::Down | KeyCode::Char('j') => match self.overview_pane {
                OverviewPane::Clusters => {
                    if key.modifiers.contains(KeyModifiers::SHIFT) {
                        self.move_overview_context(1);
                    } else if self.overview_cluster_cursor + 1 < ctx_names.len() {
                        self.overview_cluster_cursor += 1;
                    }
                }
                OverviewPane::Issues => {
                    if self.overview_issue_cursor + 1 < issues.len() {
                        self.overview_issue_cursor += 1;
                    }
                }
            }
,
            KeyCode::PageUp => match self.overview_pane {
                OverviewPane::Clusters => {
                    self.overview_cluster_cursor = self.overview_cluster_cursor.saturating_sub(10);
                }
                OverviewPane::Issues => {
                    self.overview_issue_cursor = self.overview_issue_cursor.saturating_sub(10);
                }
            },
            KeyCode::PageDown => match self.overview_pane {
                OverviewPane::Clusters => {
                    if !ctx_names.is_empty() {
                        self.overview_cluster_cursor = (self.overview_cluster_cursor + 10).min(ctx_names.len() - 1);
                    }
                }
                OverviewPane::Issues => {
                    if !issues.is_empty() {
                        self.overview_issue_cursor = (self.overview_issue_cursor + 10).min(issues.len() - 1);
                    }
                }
            },
            KeyCode::Home | KeyCode::Char('g') => match self.overview_pane {
                OverviewPane::Clusters => self.overview_cluster_cursor = 0,
                OverviewPane::Issues => self.overview_issue_cursor = 0,
            },
            KeyCode::End | KeyCode::Char('G') => match self.overview_pane {
                OverviewPane::Clusters => {
                    if !ctx_names.is_empty() {
                        self.overview_cluster_cursor = ctx_names.len() - 1;
                    }
                }
                OverviewPane::Issues => {
                    if !issues.is_empty() {
                        self.overview_issue_cursor = issues.len() - 1;
                    }
                }
            },
            KeyCode::Char('K') => {
                if self.overview_pane == OverviewPane::Clusters {
                    self.move_overview_context(-1);
                }
            }
            KeyCode::Char('J') => {
                if self.overview_pane == OverviewPane::Clusters {
                    self.move_overview_context(1);
                }
            }
            KeyCode::Enter => match self.overview_pane {
                OverviewPane::Clusters => {
                    if self.selected_contexts.len() > 1 {
                        self.screen = Screen::Resources;
                        self.refresh_metadata_and_watch();
                        self.save_view_state();
                    } else if let Some(ctx) = ctx_names.get(self.overview_cluster_cursor).cloned() {
                        self.open_single_cluster(ctx);
                    }
                }
                OverviewPane::Issues => {
                    if let Some(ci) = issues.get(self.overview_issue_cursor) {
                        let ctx = ci.context.clone();
                        let kind_name = ci.issue.kind.clone();
                        let group = ci.issue.group.clone();
                        let name = ci.issue.name.clone();
                        let ns = ci.issue.namespace.clone();
                        if let Some(k) = self
                            .available_kinds()
                            .into_iter()
                            .find(|k| k.kind == kind_name && k.group == group)
                        {
                            self.active_kind = k;
                        }
                        self.active_label_selector = None;
                        self.active_namespace = ns;
                        self.filter_text = name;
                        self.open_single_cluster(ctx);
                    }
                }
            }
,
            KeyCode::Char(' ') | KeyCode::Char('m') => {
                if self.overview_pane == OverviewPane::Clusters {
                    if let Some(ctx) = ctx_names.get(self.overview_cluster_cursor).cloned() {
                        self.toggle_cluster_multi(ctx);
                    }
                }
            }

            KeyCode::Char('e') => {
                if self.overview_pane == OverviewPane::Clusters {
                    if let Some(ctx) = ctx_names.get(self.overview_cluster_cursor).cloned() {
                        self.open_env_picker(ctx);
                    }
                }
            }

            KeyCode::Char('s') => {
                if !self.scan_running {
                    if let Some(ctx) = ctx_names.get(self.overview_cluster_cursor).cloned() {
                        self.scan_running = true;
                        self.set_toast(format!("Scanning all resources in {ctx}..."), false);
                        k8s::spawn_scan(self.state.clone(), ctx, self.tx.clone());
                    }
                }
            }
            KeyCode::Char('z') => {
                self.overview_fullscreen = !self.overview_fullscreen;
            }
            KeyCode::Char('w') => {
                self.overview_wrap = !self.overview_wrap;
            }

            KeyCode::Char('r') => {
                self.probe_all_overview();
                self.set_toast("Refreshing overview...", false);
            }
            _ => {}
        }
    }

    fn handle_resources_key(&mut self, key: KeyEvent) {
        let rows = self.filtered_rows();
        let count = rows.len();
        if self.table_cursor >= count && count > 0 {
            self.table_cursor = count - 1;
        }

        match key.code {
            KeyCode::Left | KeyCode::Char('h') => {
                if self.show_sidebar {
                    self.focus = Focus::Sidebar;
                }
            }
            KeyCode::Up | KeyCode::Char('k') => {
                if key.code == KeyCode::Up && key.modifiers.contains(KeyModifiers::SHIFT) {
                    self.extend_row_selection(&rows, -1);
                } else {
                    self.clear_row_selection();
                    self.table_cursor = self.table_cursor.saturating_sub(1);
                }
            }
            KeyCode::Down | KeyCode::Char('j') => {
                if key.code == KeyCode::Down && key.modifiers.contains(KeyModifiers::SHIFT) {
                    self.extend_row_selection(&rows, 1);
                } else {
                    self.clear_row_selection();
                    if self.table_cursor + 1 < count {
                        self.table_cursor += 1;
                    }
                }
            }
            KeyCode::PageUp => {
                self.clear_row_selection();
                self.table_cursor = self.table_cursor.saturating_sub(15);
            }
            KeyCode::PageDown => {
                self.clear_row_selection();
                if count > 0 {
                    self.table_cursor = (self.table_cursor + 15).min(count - 1);
                }
            }
            KeyCode::Char('g') => {
                self.clear_row_selection();
                self.table_cursor = 0;
            }
            KeyCode::Char('G') => {
                self.clear_row_selection();
                if count > 0 {
                    self.table_cursor = count - 1;
                }
            }
            KeyCode::Char('/') => {
                self.filter_active = true;
            }
            KeyCode::Esc => {
                if !self.selected_rows.is_empty() {
                    self.clear_row_selection();
                } else if !self.filter_text.is_empty() {
                    self.filter_text.clear();
                    self.table_cursor = 0;
                } else if let Some(prev) = self.nav_back.take() {
                    self.active_kind = prev.kind;
                    self.active_namespace = prev.namespace;
                    self.filter_text = prev.filter_text;
                    self.selected_contexts = prev.selected_contexts;
                    self.active_label_selector = None;
                    self.refresh_metadata_and_watch();
                    self.table_cursor = prev.table_cursor;
                } else if self.active_label_selector.is_some() {
                    self.active_label_selector = None;
                    self.restart_watch();
                }
            }
            KeyCode::Char('n') => {
                self.modal = Modal::NamespacePicker {
                    query: String::new(),
                    selected: 0,
                };
            }
            KeyCode::Char('[') => {
                self.cycle_kind(-1);
            }
            KeyCode::Char(']') => {
                self.cycle_kind(1);
            }
            KeyCode::Char('A') => {
                self.resource_sort = match self.resource_sort {
                    ResourceSort::NameAsc => ResourceSort::AgeNewestFirst,
                    ResourceSort::AgeNewestFirst => ResourceSort::AgeOldestFirst,
                    ResourceSort::AgeOldestFirst => ResourceSort::NameAsc,
                };
                self.table_cursor = 0;
                let label = match self.resource_sort {
                    ResourceSort::NameAsc => "Sorted by Name",
                    ResourceSort::AgeNewestFirst => "Sorted by Age (newest first)",
                    ResourceSort::AgeOldestFirst => "Sorted by Age (oldest first)",
                };
                self.set_toast(label, false);
            }
            KeyCode::Char('y') => {
                if let Some(tr) = rows.get(self.table_cursor) {
                    self.open_yaml_viewer(tr.context.clone(), tr.row.namespace.clone(), tr.row.name.clone(), YamlViewMode::Raw);
                }
            }
            KeyCode::Enter => {
                if self.active_kind.kind == "Pod" {
                    self.trigger_containers(rows.get(self.table_cursor));
                } else if self.is_workload_with_pods() {
                    self.trigger_controlled_pods(rows.get(self.table_cursor));
                } else if let Some(tr) = rows.get(self.table_cursor) {
                    self.open_yaml_viewer(tr.context.clone(), tr.row.namespace.clone(), tr.row.name.clone(), YamlViewMode::Raw);
                }
            }
            KeyCode::Char('d') => {
                if let Some(tr) = rows.get(self.table_cursor) {
                    self.open_describe_viewer(tr.context.clone(), tr.row.namespace.clone(), tr.row.name.clone());
                }
            }
            KeyCode::Char('e') => {
                if let Some(tr) = rows.get(self.table_cursor) {
                    self.open_events_viewer(tr.context.clone(), tr.row.namespace.clone(), tr.row.name.clone());
                }
            }
            KeyCode::Char('x') => {
                if let Some(tr) = rows.get(self.table_cursor) {
                    self.open_yaml_viewer(tr.context.clone(), tr.row.namespace.clone(), tr.row.name.clone(), YamlViewMode::Decoded);
                }
            }
            KeyCode::Char('i') => {
                if let Some(tr) = rows.get(self.table_cursor) {
                    self.open_yaml_viewer(tr.context.clone(), tr.row.namespace.clone(), tr.row.name.clone(), YamlViewMode::Interpreted);
                }
            }
            KeyCode::Char('l') => {
                self.trigger_logs(rows.get(self.table_cursor));
            }
            KeyCode::Char('s') => {
                self.trigger_shell(rows.get(self.table_cursor));
            }
            KeyCode::Char('X') => {
                self.trigger_debug(rows.get(self.table_cursor));
            }
            KeyCode::Char('F') => {
                self.trigger_port_forward(rows.get(self.table_cursor));
            }
            KeyCode::Char('t') if self.active_kind.kind == "CronJob" => {
                self.trigger_cronjob_action(rows.get(self.table_cursor));
            }
            KeyCode::Char('H') => {
                self.trigger_revision_history(rows.get(self.table_cursor));
            }
            KeyCode::Char('E') => {
                if let Some(tr) = rows.get(self.table_cursor) {
                    let state = self.state.clone();
                    let ctx = tr.context.clone();
                    let kind = self.active_kind.clone();
                    let ns = tr.row.namespace.clone();
                    let name = tr.row.name.clone();
                    // Load YAML synchronously on a blocking task or reuse existing? Let's spawn via tokio block_in_place in main or load via k8s.
                    // Easiest: fetch via tokio::runtime::Handle::current().block_on in main? Better: fetch YAML first or block_on in main when pending_external?
                    // Actually, let's fetch YAML right now using tokio::task::block_in_place in main, or store empty yaml and fetch in main!
                    let _ = state;
                    self.pending_external = Some(PendingExternal::EditYaml {
                        context: ctx,
                        kind,
                        namespace: ns,
                        name,
                        yaml: String::new(),
                    });
                }
            }
            KeyCode::Char('D') | KeyCode::Delete => {
                let targets = self.selected_or_current_rows(&rows);
                if !targets.is_empty() {
                    let needs_confirm: Vec<&&TableRow> = targets
                        .iter()
                        .filter(|tr| !is_row_non_running(&self.active_kind, &tr.row))
                        .collect();
                    if needs_confirm.is_empty() {
                        let del_count = targets.len();
                        let kind = self.active_kind.clone();
                        for tr in targets {
                            k8s::spawn_delete(
                                self.state.clone(),
                                tr.context.clone(),
                                kind.clone(),
                                tr.row.namespace.clone(),
                                tr.row.name.clone(),
                                self.tx.clone(),
                            );
                        }
                        self.clear_row_selection();
                        if del_count > 1 {
                            self.set_toast(format!("Deleting {del_count} {}...", kind.plural), false);
                        }
                    } else if targets.len() == 1 {
                        let tr = targets[0];
                        let is_prod = self.context_env(&tr.context) == Some(Env::Prod);
                        self.modal = Modal::Confirm {
                            kind: ConfirmKind::Delete {
                                context: tr.context.clone(),
                                kind: self.active_kind.clone(),
                                namespace: tr.row.namespace.clone(),
                                name: tr.row.name.clone(),
                                is_prod,
                            },
                            typed: String::new(),
                        };
                    } else {
                        let is_prod = needs_confirm
                            .iter()
                            .any(|tr| self.context_env(&tr.context) == Some(Env::Prod));
                        let items = targets
                            .iter()
                            .map(|tr| ResourceTarget {
                                context: tr.context.clone(),
                                kind: self.active_kind.clone(),
                                namespace: tr.row.namespace.clone(),
                                name: tr.row.name.clone(),
                            })
                            .collect();
                        self.modal = Modal::Confirm {
                            kind: ConfirmKind::DeleteMany { items, is_prod },
                            typed: String::new(),
                        };
                    }
                }
            }
            KeyCode::Char('r') => {
                if k8s::is_restartable(&self.active_kind) {
                    let targets = self.selected_or_current_rows(&rows);
                    if targets.len() > 1 {
                        let items = targets
                            .iter()
                            .map(|tr| ResourceTarget {
                                context: tr.context.clone(),
                                kind: self.active_kind.clone(),
                                namespace: tr.row.namespace.clone(),
                                name: tr.row.name.clone(),
                            })
                            .collect();
                        self.modal = Modal::Confirm {
                            kind: ConfirmKind::RestartMany { items },
                            typed: String::new(),
                        };
                    } else {
                        self.trigger_rollout_restart_action(rows.get(self.table_cursor));
                    }
                } else if self.active_kind.kind == "Pod" {
                    if let Some(tr) = rows.get(self.table_cursor) {
                        let ns = tr.row.namespace.clone().unwrap_or_else(|| "default".into());
                        self.open_resize_prompt(tr.context.clone(), ns, tr.row.name.clone(), None);
                    }
                }
            }

            KeyCode::Char('S') => {
                if matches!(
                    self.active_kind.kind.as_str(),
                    "Deployment" | "StatefulSet" | "ReplicaSet"
                ) {
                    if let Some(tr) = rows.get(self.table_cursor) {
                        self.modal = Modal::ScalePrompt {
                            context: tr.context.clone(),
                            kind: self.active_kind.clone(),
                            namespace: tr.row.namespace.clone(),
                            name: tr.row.name.clone(),
                            input: String::new(),
                        };
                    }
                }
            }

            KeyCode::Char('c') => {
                if self.active_kind.kind == "Node" {
                    if let Some(tr) = rows.get(self.table_cursor) {
                        let cordoned = tr
                            .row
                            .cells
                            .first()
                            .is_some_and(|s| s.contains("SchedulingDisabled"));
                        self.modal = Modal::Confirm {
                            kind: ConfirmKind::Cordon {
                                context: tr.context.clone(),
                                name: tr.row.name.clone(),
                                cordon: !cordoned,
                            },
                            typed: String::new(),
                        };
                    }
                } else {
                    self.trigger_containers(rows.get(self.table_cursor));
                }
            }
            KeyCode::Char('C') => {
                self.trigger_containers(rows.get(self.table_cursor));
            }

            KeyCode::Char('p') => {
                if self.active_kind.kind == "CronJob" {
                    if let Some(tr) = rows.get(self.table_cursor) {
                        if let Some(ns) = tr.row.namespace.clone() {
                            let suspended = tr.row.cells.get(1).is_some_and(|s| s == "True");
                            self.modal = Modal::Confirm {
                                kind: ConfirmKind::SuspendCronJob {
                                    context: tr.context.clone(),
                                    namespace: ns,
                                    name: tr.row.name.clone(),
                                    suspend: !suspended,
                                },
                                typed: String::new(),
                            };
                        }
                    }
                } else {
                    self.trigger_controlled_pods(rows.get(self.table_cursor));
                }
            }
            KeyCode::Right => {
                if self.is_workload_with_pods() {
                    self.trigger_controlled_pods(rows.get(self.table_cursor));
                }
            }
            KeyCode::Char('w') => {
                self.table_wrap = !self.table_wrap;
            }

            _ => {}
        }
    }

    fn clear_row_selection(&mut self) {
        self.selected_rows.clear();
        self.selection_anchor = None;
    }

    fn extend_row_selection(&mut self, rows: &[TableRow], delta: isize) {
        if rows.is_empty() {
            return;
        }
        let anchor = self.selection_anchor.unwrap_or(self.table_cursor).min(rows.len() - 1);
        self.selection_anchor = Some(anchor);
        let next = (self.table_cursor as isize + delta).clamp(0, rows.len() as isize - 1) as usize;
        self.table_cursor = next;
        let lo = anchor.min(next);
        let hi = anchor.max(next);
        self.selected_rows.clear();
        for tr in &rows[lo..=hi] {
            self.selected_rows.insert((tr.context.clone(), tr.row.uid.clone()));
        }
    }

    fn selected_or_current_rows<'a>(&self, rows: &'a [TableRow]) -> Vec<&'a TableRow> {
        if !self.selected_rows.is_empty() {
            let picked: Vec<&TableRow> = rows
                .iter()
                .filter(|tr| self.selected_rows.contains(&(tr.context.clone(), tr.row.uid.clone())))
                .collect();
            if !picked.is_empty() {
                return picked;
            }
        }
        rows.get(self.table_cursor).into_iter().collect()
    }

    fn cycle_kind(&mut self, delta: isize) {
        self.clear_row_selection();
        let builtins = k8s::builtin_kinds();
        let pos = builtins
            .iter()
            .position(|k| k.kind == self.active_kind.kind && k.group == self.active_kind.group)
            .unwrap_or(0) as isize;
        let len = builtins.len() as isize;
        let next = ((pos + delta).rem_euclid(len)) as usize;
        self.active_kind = builtins[next].clone();
        self.active_label_selector = None;
        self.nav_back = None;
        self.restart_watch();
    }

    fn open_yaml_viewer(
        &mut self,
        context: String,
        namespace: Option<String>,
        name: String,
        mode: YamlViewMode,
    ) {
        let kind = self.active_kind.clone();
        self.modal = Modal::YamlViewer {
            context: context.clone(),
            kind: kind.clone(),
            namespace: namespace.clone(),
            name: name.clone(),
            raw_lines: Vec::new(),
            managed_fields_lines: Vec::new(),
            lines: Vec::new(),
            mode,
            fullscreen: false,
            scroll: 0,
            search_active: false,
            search_text: String::new(),
            search_match: None,
            loading: true,
            error: None,
        };
        k8s::spawn_yaml(self.state.clone(), context, kind, namespace, name, self.tx.clone());
    }

    fn open_describe_viewer(
        &mut self,
        context: String,
        namespace: Option<String>,
        name: String,
    ) {
        let kind = self.active_kind.clone();
        self.modal = Modal::DescribeViewer {
            context: context.clone(),
            kind: kind.clone(),
            namespace: namespace.clone(),
            name: name.clone(),
            lines: Vec::new(),
            fullscreen: false,
            wrap: true,
            scroll: 0,
            search_active: false,
            search_text: String::new(),
            search_match: None,
            loading: true,
            error: None,
        };
        k8s::spawn_describe(self.state.clone(), context, kind, namespace, name, self.tx.clone());
    }

    fn trigger_rollout_restart_action(&mut self, row: Option<&TableRow>) {
        if !k8s::is_restartable(&self.active_kind) {
            self.set_toast(
                format!("Rollout restart is not supported for {}", self.active_kind.kind),
                true,
            );
            return;
        }
        let Some(tr) = row else {
            self.set_toast(format!("No {} selected to restart", self.active_kind.kind), true);
            return;
        };
        self.modal = Modal::Confirm {
            kind: ConfirmKind::Restart {
                context: tr.context.clone(),
                kind: self.active_kind.clone(),
                namespace: tr.row.namespace.clone(),
                name: tr.row.name.clone(),
            },
            typed: String::new(),
        };
    }

    fn trigger_cronjob_action(&mut self, row: Option<&TableRow>) {
        if self.active_kind.kind != "CronJob" {
            self.set_toast("Trigger is available on CronJobs", true);
            return;
        }
        let Some(tr) = row else {
            self.set_toast("No CronJob selected to trigger", true);
            return;
        };
        let ns = tr.row.namespace.clone().unwrap_or_else(|| "default".into());
        self.modal = Modal::Confirm {
            kind: ConfirmKind::TriggerCronJob {
                context: tr.context.clone(),
                namespace: ns,
                name: tr.row.name.clone(),
            },
            typed: String::new(),
        };
    }

    fn open_events_viewer(
        &mut self,
        context: String,
        namespace: Option<String>,
        name: String,
    ) {
        let kind = self.active_kind.clone();
        self.modal = Modal::EventsViewer {
            target: EventsTarget::Resource {
                context: context.clone(),
                kind: kind.clone(),
                namespace: namespace.clone(),
                name: name.clone(),
            },
            lines: Vec::new(),
            fullscreen: false,
            wrap: true,
            scroll: 0,
            filter_active: false,
            filter_text: String::new(),
            search_active: false,
            search_text: String::new(),
            search_match: None,
            loading: true,
            error: None,
        };
        k8s::spawn_resource_events(self.state.clone(), context, kind, namespace, name, self.tx.clone());
    }

    fn open_cluster_events_viewer(&mut self) {
        let contexts = if self.selected_contexts.is_empty() {
            self.contexts.first().map(|c| vec![c.name.clone()]).unwrap_or_default()
        } else {
            self.selected_contexts.clone()
        };
        let namespace = self.active_namespace.clone();
        self.modal = Modal::EventsViewer {
            target: EventsTarget::Cluster {
                contexts: contexts.clone(),
                namespace: namespace.clone(),
            },
            lines: Vec::new(),
            fullscreen: false,
            wrap: true,
            scroll: 0,
            filter_active: false,
            filter_text: String::new(),
            search_active: false,
            search_text: String::new(),
            search_match: None,
            loading: true,
            error: None,
        };
        k8s::spawn_cluster_events(self.state.clone(), contexts, namespace, self.tx.clone());
    }

    fn open_debug_prompt(
        &mut self,
        context: String,
        namespace: Option<String>,
        name: String,
        is_node: bool,
    ) {
        self.modal = Modal::DebugPrompt {
            context: context.clone(),
            namespace: namespace.clone(),
            name: name.clone(),
            is_node,
            selected_preset: 0,
            custom_image: String::new(),
            containers: Vec::new(),
            selected_target: 0,
            focus_target: false,
        };
        if !is_node {
            if let Some(ns) = namespace {
                k8s::spawn_containers(self.state.clone(), context, ns, name, self.tx.clone());
            }
        }
    }

    fn open_ssh_prompt(&mut self, context: String, node: String, internal_ip: Option<String>) {
        let mut addresses = Vec::new();
        if let Some(ip) = internal_ip.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
            addresses.push(k8s::NodeAddress {
                kind: "InternalIP".into(),
                address: ip,
            });
        }
        if !addresses.iter().any(|a| a.address == node) {
            addresses.push(k8s::NodeAddress {
                kind: "Node name".into(),
                address: node.clone(),
            });
        }
        self.modal = Modal::SshPrompt {
            context: context.clone(),
            node: node.clone(),
            addresses,
            selected: 0,
            custom_target: String::new(),
            user: String::new(),
            extra_args: String::new(),
            focus_field: 0,
            loading: true,
        };
        k8s::spawn_node_addresses(self.state.clone(), context, node, self.tx.clone());
    }

    fn open_containers_view(&mut self, context: String, namespace: String, pod: String) {
        self.modal = Modal::None;
        self.containers_view = Some(ContainersViewState {
            context: context.clone(),
            namespace: namespace.clone(),
            pod: pod.clone(),
            containers: Vec::new(),
            selected: 0,
            loading: true,
            error: None,
        });
        self.screen = Screen::Containers;
        self.focus = Focus::Main;
        k8s::spawn_pod_containers(self.state.clone(), context, namespace, pod, self.tx.clone());
    }

    fn open_container_picker(
        &mut self,
        context: String,
        namespace: String,
        pod: String,
        purpose: ContainerPurpose,
    ) {
        self.modal = Modal::ContainerPicker {
            context: context.clone(),
            namespace: namespace.clone(),
            pod: pod.clone(),
            purpose,
            containers: Vec::new(),
            selected: 0,
            loading: true,
        };
        k8s::spawn_containers(self.state.clone(), context, namespace, pod, self.tx.clone());
    }

    fn open_resize_prompt(
        &mut self,
        context: String,
        namespace: String,
        pod: String,
        preferred_container: Option<String>,
    ) {
        self.modal = Modal::ResizePrompt {
            context: context.clone(),
            namespace: namespace.clone(),
            pod: pod.clone(),
            containers: Vec::new(),
            selected_container: 0,
            active_field: 0,
            preferred_container,
            loading: true,
        };
        k8s::spawn_pod_resize_info(self.state.clone(), context, namespace, pod, self.tx.clone());
    }

    fn open_port_forward_prompt(
        &mut self,
        context: String,
        namespace: String,
        kind: String,
        name: String,
    ) {
        let active = k8s::list_port_forwards(&self.state);
        self.modal = Modal::PortForwardPrompt {
            context: context.clone(),
            namespace: namespace.clone(),
            kind: kind.clone(),
            name: name.clone(),
            input: String::new(),
            ports: Vec::new(),
            ports_loading: true,
            selected_port: 0,
            active,
            selected_active: 0,
            focus_active: false,
        };
        k8s::spawn_available_ports(self.state.clone(), context, namespace, kind, name, self.tx.clone());
    }

    fn open_pod_picker(
        &mut self,
        context: String,
        namespace: String,
        workload_kind: String,
        workload_name: String,
        purpose: PodPurpose,
    ) {
        self.modal = Modal::PodPicker {
            context: context.clone(),
            namespace: namespace.clone(),
            workload_kind: workload_kind.clone(),
            workload_name: workload_name.clone(),
            purpose,
            pods: Vec::new(),
            selected: 0,
            loading: true,
            error: None,
        };
        k8s::spawn_workload_pods(
            self.state.clone(),
            context,
            namespace,
            workload_kind,
            workload_name,
            self.tx.clone(),
        );
    }

    fn launch_pod_purpose(
        &mut self,
        purpose: PodPurpose,
        context: String,
        namespace: String,
        pod: String,
    ) {
        match purpose {
            PodPurpose::Logs => self.open_container_picker(context, namespace, pod, ContainerPurpose::Logs),
            PodPurpose::Shell => self.open_container_picker(context, namespace, pod, ContainerPurpose::Shell),
            PodPurpose::Containers => self.open_containers_view(context, namespace, pod),
            PodPurpose::Debug => self.open_debug_prompt(context, Some(namespace), pod, false),
            PodPurpose::PortForward => self.open_port_forward_prompt(context, namespace, "Pod".into(), pod),
        }
    }

    fn is_workload_with_pods(&self) -> bool {
        matches!(
            self.active_kind.kind.as_str(),
            "Deployment" | "StatefulSet" | "DaemonSet" | "Job" | "CronJob"
        )
    }

    fn trigger_logs(&mut self, row: Option<&TableRow>) {
        if self.active_kind.kind == "Pod" {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_container_picker(tr.context.clone(), ns, tr.row.name.clone(), ContainerPurpose::Logs);
                }
            }
        } else if self.is_workload_with_pods() {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_pod_picker(
                        tr.context.clone(),
                        ns,
                        self.active_kind.kind.clone(),
                        tr.row.name.clone(),
                        PodPurpose::Logs,
                    );
                }
            }
        } else {
            self.set_toast("Logs are available for Pods, Deployments, and StatefulSets", true);
        }
    }

    fn trigger_shell(&mut self, row: Option<&TableRow>) {
        if self.active_kind.kind == "Pod" {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_container_picker(tr.context.clone(), ns, tr.row.name.clone(), ContainerPurpose::Shell);
                }
            }
        } else if self.active_kind.kind == "Node" {
            if let Some(tr) = row {
                let internal_ip = tr
                    .row
                    .cells
                    .get(3)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                self.open_ssh_prompt(tr.context.clone(), tr.row.name.clone(), internal_ip);
            }
        } else if self.is_workload_with_pods() {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_pod_picker(
                        tr.context.clone(),
                        ns,
                        self.active_kind.kind.clone(),
                        tr.row.name.clone(),
                        PodPurpose::Shell,
                    );
                }
            }
        } else {
            self.set_toast("Shell is available for Pods, Nodes, Deployments, and StatefulSets", true);
        }
    }

    fn trigger_debug(&mut self, row: Option<&TableRow>) {
        if self.active_kind.kind == "Pod" {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_debug_prompt(tr.context.clone(), Some(ns), tr.row.name.clone(), false);
                }
            }
        } else if self.active_kind.kind == "Node" {
            if let Some(tr) = row {
                self.open_debug_prompt(tr.context.clone(), None, tr.row.name.clone(), true);
            }
        } else if self.is_workload_with_pods() {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_pod_picker(
                        tr.context.clone(),
                        ns,
                        self.active_kind.kind.clone(),
                        tr.row.name.clone(),
                        PodPurpose::Debug,
                    );
                }
            }
        } else {
            self.set_toast("Debug container is available for Pods, Nodes, Deployments, and StatefulSets", true);
        }
    }

    fn trigger_port_forward(&mut self, row: Option<&TableRow>) {
        if matches!(self.active_kind.kind.as_str(), "Pod" | "Service") {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_port_forward_prompt(
                        tr.context.clone(),
                        ns,
                        self.active_kind.kind.clone(),
                        tr.row.name.clone(),
                    );
                }
            }
        } else if self.is_workload_with_pods() {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_pod_picker(
                        tr.context.clone(),
                        ns,
                        self.active_kind.kind.clone(),
                        tr.row.name.clone(),
                        PodPurpose::PortForward,
                    );
                }
            }
        } else {
            self.set_toast("Port-forward is available for Pods, Services, Deployments, and StatefulSets", true);
        }
    }

    fn trigger_containers(&mut self, row: Option<&TableRow>) {
        if self.active_kind.kind == "Pod" {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_containers_view(tr.context.clone(), ns, tr.row.name.clone());
                }
            } else {
                self.set_toast("No pod selected", true);
            }
        } else if self.is_workload_with_pods() {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    self.open_pod_picker(
                        tr.context.clone(),
                        ns,
                        self.active_kind.kind.clone(),
                        tr.row.name.clone(),
                        PodPurpose::Containers,
                    );
                }
            } else {
                self.set_toast("No workload selected", true);
            }
        } else {
            self.set_toast("Containers view is available for Pods, Deployments, and StatefulSets", true);
        }
    }

    fn trigger_controlled_pods(&mut self, row: Option<&TableRow>) {
        if self.is_workload_with_pods() {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    let kind = self.active_kind.kind.clone();
                    let name = tr.row.name.clone();
                    let ctx = tr.context.clone();
                    self.pending_pod_nav = Some((ctx.clone(), ns.clone(), kind.clone(), name.clone()));
                    self.set_toast(format!("Loading controlled pods for {kind}/{name}..."), false);
                    k8s::spawn_workload_pods(self.state.clone(), ctx, ns, kind, name, self.tx.clone());
                }
            } else {
                self.set_toast("No workload selected", true);
            }
        } else {
            self.set_toast("Controlled pods navigation is available for Deployments and StatefulSets", true);
        }
    }

    fn trigger_revision_history(&mut self, row: Option<&TableRow>) {
        if matches!(
            self.active_kind.kind.as_str(),
            "Deployment" | "StatefulSet" | "DaemonSet"
        ) {
            if let Some(tr) = row {
                if let Some(ns) = tr.row.namespace.clone() {
                    let ctx = tr.context.clone();
                    let kind = self.active_kind.kind.clone();
                    let name = tr.row.name.clone();
                    self.modal = Modal::RevisionHistory {
                        context: ctx.clone(),
                        namespace: ns.clone(),
                        kind: kind.clone(),
                        name: name.clone(),
                        revisions: Vec::new(),
                        selected: 0,
                        diff_scroll: 0,
                        focus_diff: false,
                        show_full: false,
                        loading: true,
                        error: None,
                    };
                    k8s::spawn_revisions(self.state.clone(), ctx, ns, kind, name, self.tx.clone());
                }
            } else {
                self.set_toast("No workload selected", true);
            }
        } else {
            self.set_toast(
                "Revision history is available for Deployments, StatefulSets, and DaemonSets",
                true,
            );
        }
    }

    fn launch_container_purpose(
        &mut self,
        purpose: ContainerPurpose,
        context: String,
        namespace: String,
        pod: String,
        container: Option<String>,
        containers: Vec<String>,
    ) {
        match purpose {
            ContainerPurpose::Logs => {
                self.open_logs_viewer_with_containers(context, namespace, pod, container, containers);
            }
            ContainerPurpose::Shell => {
                self.modal = Modal::None;
                self.pending_external = Some(PendingExternal::Shell {
                    context,
                    namespace,
                    pod,
                    container,
                });
            }
        }
    }

    fn open_logs_viewer_with_containers(
        &mut self,
        context: String,
        namespace: String,
        pod: String,
        container: Option<String>,
        containers: Vec<String>,
    ) {
        if let Some(h) = self.log_handle.take() {
            h.abort();
        }
        self.log_gen += 1;
        let generation = self.log_gen;
        self.modal = Modal::LogsViewer {
            context: context.clone(),
            namespace: namespace.clone(),
            pod: pod.clone(),
            container: container.clone(),
            containers,
            lines: Vec::new(),
            fullscreen: false,
            scroll: 0,
            follow: true,
            timestamps: false,
            wrap: false,
            filter_active: false,
            filter_text: String::new(),
            search_active: false,
            search_text: String::new(),
            search_match: None,
            container_picker: None,
            generation,
            error: None,
        };
        self.log_handle = Some(k8s::spawn_logs(
            self.state.clone(),
            generation,
            context,
            namespace,
            pod,
            container,
            true,
            false,
            self.tx.clone(),
        ));
    }

    #[allow(dead_code)]
    fn open_logs_viewer(&mut self, context: String, namespace: String, pod: String) {
        if let Some(h) = self.log_handle.take() {
            h.abort();
        }
        self.log_gen += 1;
        let generation = self.log_gen;
        self.modal = Modal::LogsViewer {
            context: context.clone(),
            namespace: namespace.clone(),
            pod: pod.clone(),
            container: None,
            containers: Vec::new(),
            lines: Vec::new(),
            fullscreen: false,
            scroll: 0,
            follow: true,
            timestamps: false,
            wrap: false,
            filter_active: false,
            filter_text: String::new(),
            search_active: false,
            search_text: String::new(),
            search_match: None,
            container_picker: None,
            generation,
            error: None,
        };
        k8s::spawn_containers(
            self.state.clone(),
            context.clone(),
            namespace.clone(),
            pod.clone(),
            self.tx.clone(),
        );
        self.log_handle = Some(k8s::spawn_logs(
            self.state.clone(),
            generation,
            context,
            namespace,
            pod,
            None,
            true,
            false,
            self.tx.clone(),
        ));
    }

    fn restart_logs_stream(&mut self) {
        if let Modal::LogsViewer {
            context,
            namespace,
            pod,
            container,
            lines,
            scroll,
            follow,
            timestamps,
            generation,
            error,
            ..
        } = &mut self.modal
        {
            if let Some(h) = self.log_handle.take() {
                h.abort();
            }
            self.log_gen += 1;
            *generation = self.log_gen;
            lines.clear();
            *scroll = 0;
            *error = None;
            self.log_handle = Some(k8s::spawn_logs(
                self.state.clone(),
                *generation,
                context.clone(),
                namespace.clone(),
                pod.clone(),
                container.clone(),
                *follow,
                *timestamps,
                self.tx.clone(),
            ));
        }
    }

    fn handle_modal_key(&mut self, key: KeyEvent) {
        match &mut self.modal {
            Modal::None => {}
            Modal::Help {
                scroll,
                filter_active,
                filter_text,
            } => {
                if *filter_active {
                    match key.code {
                        KeyCode::Esc => {
                            *filter_active = false;
                            filter_text.clear();
                            *scroll = 0;
                        }
                        KeyCode::Enter => {
                            *filter_active = false;
                            *scroll = 0;
                        }
                        KeyCode::Backspace => {
                            filter_text.pop();
                            *scroll = 0;
                        }
                        KeyCode::Char(ch) => {
                            filter_text.push(ch);
                            *scroll = 0;
                        }
                        _ => {}
                    }
                    return;
                }
                match key.code {
                    KeyCode::Esc => {
                        if !filter_text.is_empty() {
                            filter_text.clear();
                            *scroll = 0;
                        } else {
                            self.modal = Modal::None;
                        }
                    }
                    KeyCode::Enter | KeyCode::Char('?') | KeyCode::Char('q') => {
                        self.modal = Modal::None;
                    }
                    KeyCode::Char('/') => *filter_active = true,
                    KeyCode::Char('f') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        *filter_active = true;
                    }
                    KeyCode::Up | KeyCode::Char('k') => *scroll = scroll.saturating_sub(1),
                    KeyCode::Down | KeyCode::Char('j') => *scroll = scroll.saturating_add(1),
                    KeyCode::PageUp => *scroll = scroll.saturating_sub(10),
                    KeyCode::PageDown => *scroll = scroll.saturating_add(10),
                    KeyCode::Char('g') => *scroll = 0,
                    KeyCode::Char('G') => *scroll = usize::MAX,
                    _ => {}
                }
            }
            Modal::CommandPalette { query, selected } => match key.code {
                KeyCode::Esc => self.modal = Modal::None,
                KeyCode::Up => *selected = selected.saturating_sub(1),
                KeyCode::Down => {
                    let q = query.clone();
                    let cur = *selected;
                    let len = self.palette_items(&q).len();
                    if cur + 1 < len {
                        if let Modal::CommandPalette { selected, .. } = &mut self.modal {
                            *selected = cur + 1;
                        }
                    }
                }
                KeyCode::PageUp => {
                    *selected = selected.saturating_sub(10);
                }
                KeyCode::PageDown => {
                    let q = query.clone();
                    let cur = *selected;
                    let len = self.palette_items(&q).len();
                    if len > 0 {
                        if let Modal::CommandPalette { selected, .. } = &mut self.modal {
                            *selected = (cur + 10).min(len - 1);
                        }
                    }
                }
                KeyCode::Backspace => {
                    query.pop();
                    *selected = 0;
                }
                KeyCode::Char(ch) => {
                    query.push(ch);
                    *selected = 0;
                }
                KeyCode::Enter => {
                    let q = query.clone();
                    let sel = *selected;
                    let items = self.palette_items(&q);
                    if let Some(item) = items.get(sel).cloned() {
                        self.modal = Modal::None;
                        match item {
                            PaletteItem::Overview => {
                                self.screen = Screen::Overview;
                                self.focus = Focus::Main;
                            }
                            PaletteItem::Utilization => {
                                self.open_utilization();
                            }
                            PaletteItem::ClusterEvents => {
                                self.open_cluster_events_viewer();
                            }
                            PaletteItem::Kind(k) => {
                                self.active_kind = k;
                                self.active_label_selector = None;
                                self.nav_back = None;
                                if self.selected_contexts.is_empty() {
                                    if let Some(c) = self.contexts.first().map(|x| x.name.clone()) {
                                        self.selected_contexts = vec![c];
                                    }
                                }
                                self.screen = Screen::Resources;
                                self.refresh_metadata_and_watch();
                            }
                            PaletteItem::Context(ctx) => {
                                self.open_single_cluster(ctx);
                            }
                            PaletteItem::KubeContext { name, namespace } => {
                                self.open_context(name, namespace);
                            }
                            PaletteItem::SetClusterEnv => {
                                if let Some(ctx) = self.focused_context() {
                                    self.open_env_picker(ctx);
                                }
                            }
                            PaletteItem::ScanIssues => {
                                self.screen = Screen::Overview;
                                if let Some(ctx) = self.contexts.get(self.overview_cluster_cursor).map(|c| c.name.clone()) {
                                    self.scan_running = true;
                                    self.set_toast(format!("Scanning all resources in {ctx}..."), false);
                                    k8s::spawn_scan(self.state.clone(), ctx, self.tx.clone());
                                }
                            }
                            PaletteItem::ReloadKubeconfig => {
                                let report = self.state.reload();
                                self.contexts = report.contexts;
                                self.kube_errors = report.errors;
                                self.probe_all_overview();
                                self.set_toast("Reloaded kubeconfig", false);
                            }
                            PaletteItem::Describe => {
                                let rows = self.filtered_rows();
                                if let Some(tr) = rows.get(self.table_cursor) {
                                    self.open_describe_viewer(
                                        tr.context.clone(),
                                        tr.row.namespace.clone(),
                                        tr.row.name.clone(),
                                    );
                                } else {
                                    self.set_toast("No resource selected to describe", true);
                                }
                            }
                            PaletteItem::Events => {
                                let rows = self.filtered_rows();
                                if let Some(tr) = rows.get(self.table_cursor) {
                                    self.open_events_viewer(
                                        tr.context.clone(),
                                        tr.row.namespace.clone(),
                                        tr.row.name.clone(),
                                    );
                                } else {
                                    self.set_toast("No resource selected for events", true);
                                }
                            }
                            PaletteItem::Containers => {
                                let rows = self.filtered_rows();
                                self.trigger_containers(rows.get(self.table_cursor));
                            }
                            PaletteItem::Resize => {
                                if self.screen == Screen::Containers {
                                    if let Some(cv) = &self.containers_view {
                                        let cname = cv.containers.get(cv.selected).map(|c| c.name.clone());
                                        let (ctx, ns, p) = (cv.context.clone(), cv.namespace.clone(), cv.pod.clone());
                                        self.open_resize_prompt(ctx, ns, p, cname);
                                        return;
                                    }
                                }
                                let rows = self.filtered_rows();
                                if self.active_kind.kind == "Pod" {
                                    if let Some(tr) = rows.get(self.table_cursor) {
                                        let ns = tr.row.namespace.clone().unwrap_or_else(|| "default".into());
                                        self.open_resize_prompt(tr.context.clone(), ns, tr.row.name.clone(), None);
                                    } else {
                                        self.set_toast("No Pod selected to resize", true);
                                    }
                                } else {
                                    self.set_toast("Resize is available on Pods (or inside Containers view)", true);
                                }
                            }
                            PaletteItem::Debug => {
                                let rows = self.filtered_rows();
                                self.trigger_debug(rows.get(self.table_cursor));
                            }
                            PaletteItem::ControlledPods => {
                                let rows = self.filtered_rows();
                                self.trigger_controlled_pods(rows.get(self.table_cursor));
                            }
                            PaletteItem::RevisionHistory => {
                                let rows = self.filtered_rows();
                                self.trigger_revision_history(rows.get(self.table_cursor));
                            }
                            PaletteItem::RolloutRestart => {
                                let rows = self.filtered_rows();
                                self.trigger_rollout_restart_action(rows.get(self.table_cursor));
                            }
                            PaletteItem::TriggerCronJob => {
                                let rows = self.filtered_rows();
                                self.trigger_cronjob_action(rows.get(self.table_cursor));
                            }
                            PaletteItem::ToggleMouse => {
                                self.mouse_capture = !self.mouse_capture;
                                let msg = if self.mouse_capture {
                                    "Mouse capture ON (hold Shift to select text)"
                                } else {
                                    "Mouse capture OFF (text selectable)"
                                };
                                self.set_toast(msg, false);
                            }
                            PaletteItem::ToggleWrap => {
                                if self.screen == Screen::Overview {
                                    self.overview_wrap = !self.overview_wrap;
                                } else {
                                    self.table_wrap = !self.table_wrap;
                                }
                            }
                        }
                    } else {
                        self.modal = Modal::None;
                    }
                }
                _ => {}
            },
            Modal::NamespacePicker { query, selected } => match key.code {
                KeyCode::Esc => self.modal = Modal::None,
                KeyCode::Up => *selected = selected.saturating_sub(1),
                KeyCode::Down => {
                    let q = query.clone();
                    let cur = *selected;
                    let len = self.filtered_namespaces(&q).len();
                    if cur + 1 < len {
                        if let Modal::NamespacePicker { selected, .. } = &mut self.modal {
                            *selected = cur + 1;
                        }
                    }
                }
                KeyCode::Backspace => {
                    query.pop();
                    *selected = 0;
                }
                KeyCode::Char(ch) => {
                    query.push(ch);
                    *selected = 0;
                }
                KeyCode::Enter => {
                    let q = query.clone();
                    let sel = *selected;
                    let items = self.filtered_namespaces(&q);
                    if let Some(ns) = items.get(sel).cloned() {
                        self.active_namespace = ns;
                        self.active_label_selector = None;
                        self.nav_back = None;
                        self.modal = Modal::None;
                        self.restart_watch();
                    }
                }
                _ => {}
            },
            Modal::DescribeViewer {
                kind,
                name,
                lines,
                fullscreen,
                wrap,
                scroll,
                search_active,
                search_text,
                search_match,
                ..
            } => {
                if handle_viewer_search_key(key, lines, scroll, search_active, search_text, search_match) {
                    return;
                }
                match key.code {
                    KeyCode::Esc | KeyCode::Char('q') => self.modal = Modal::None,
                    KeyCode::Up | KeyCode::Char('k') => *scroll = scroll.saturating_sub(1),
                    KeyCode::Down | KeyCode::Char('j') => {
                        if *scroll + 1 < lines.len() {
                            *scroll += 1;
                        }
                    }
                    KeyCode::PageUp => *scroll = scroll.saturating_sub(20),
                    KeyCode::PageDown => {
                        if !lines.is_empty() {
                            *scroll = (*scroll + 20).min(lines.len() - 1);
                        }
                    }
                    KeyCode::Char('g') => *scroll = 0,
                    KeyCode::Char('G') => {
                        if !lines.is_empty() {
                            *scroll = lines.len() - 1;
                        }
                    }
                    KeyCode::Char('z') => {
                        *fullscreen = !*fullscreen;
                    }
                    KeyCode::Char('w') => {
                        *wrap = !*wrap;
                    }
                    KeyCode::Char('c') => {
                        let text = lines.join("\n");
                        let msg = format!("Copied {} {} describe output", kind.kind, name);
                        copy_to_clipboard(&text);
                        self.set_toast(msg, false);
                    }
                    _ => {}
                }
            }
            Modal::EventsViewer {
                target,
                lines,
                fullscreen,
                wrap,
                scroll,
                filter_active,
                filter_text,
                search_active,
                search_text,
                search_match,
                loading,
                ..
            } => {
                if *filter_active {
                    match key.code {
                        KeyCode::Esc => {
                            *filter_active = false;
                            filter_text.clear();
                            *scroll = 0;
                        }
                        KeyCode::Enter => {
                            *filter_active = false;
                            *scroll = 0;
                        }
                        KeyCode::Backspace => {
                            filter_text.pop();
                            *scroll = 0;
                        }
                        KeyCode::Char(ch) => {
                            filter_text.push(ch);
                            *scroll = 0;
                        }
                        _ => {}
                    }
                    return;
                }
                if *search_active {
                    match key.code {
                        KeyCode::Esc => {
                            *search_active = false;
                            search_text.clear();
                            *search_match = None;
                        }
                        KeyCode::Enter => {
                            *search_active = false;
                        }
                        KeyCode::Backspace => {
                            search_text.pop();
                            let mut unused_follow = false;
                            jump_log_search(lines, filter_text, search_text, *scroll, true, search_match, scroll, &mut unused_follow);
                        }
                        KeyCode::Char(ch) => {
                            search_text.push(ch);
                            let mut unused_follow = false;
                            jump_log_search(lines, filter_text, search_text, *scroll, true, search_match, scroll, &mut unused_follow);
                        }
                        _ => {}
                    }
                    return;
                }
                let fq = filter_text.trim().to_lowercase();
                let visible_count = lines
                    .iter()
                    .filter(|l| fq.is_empty() || l.to_lowercase().contains(&fq))
                    .count();
                match key.code {
                    KeyCode::Esc => {
                        if !search_text.is_empty() {
                            search_text.clear();
                            *search_match = None;
                        } else if !filter_text.is_empty() {
                            filter_text.clear();
                            *scroll = 0;
                        } else {
                            self.modal = Modal::None;
                        }
                    }
                    KeyCode::Char('q') => self.modal = Modal::None,
                    KeyCode::Char('/') => {
                        *filter_active = true;
                    }
                    KeyCode::Char('s') => {
                        *search_active = true;
                    }
                    KeyCode::Char('f') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        *search_active = true;
                    }
                    KeyCode::Char('n') if !search_text.trim().is_empty() => {
                        let from = search_match.map(|i| i + 1).unwrap_or(*scroll);
                        let mut unused_follow = false;
                        jump_log_search(lines, filter_text, search_text, from, true, search_match, scroll, &mut unused_follow);
                    }
                    KeyCode::Char('N') if !search_text.trim().is_empty() => {
                        let from = search_match.unwrap_or(*scroll);
                        let mut unused_follow = false;
                        jump_log_search(lines, filter_text, search_text, from, false, search_match, scroll, &mut unused_follow);
                    }
                    KeyCode::Up | KeyCode::Char('k') => *scroll = scroll.saturating_sub(1),
                    KeyCode::Down | KeyCode::Char('j') => {
                        if *scroll + 1 < visible_count {
                            *scroll += 1;
                        }
                    }
                    KeyCode::PageUp => *scroll = scroll.saturating_sub(20),
                    KeyCode::PageDown => {
                        if visible_count > 0 {
                            *scroll = (*scroll + 20).min(visible_count - 1);
                        }
                    }
                    KeyCode::Char('g') => *scroll = 0,
                    KeyCode::Char('G') => {
                        if visible_count > 0 {
                            *scroll = visible_count - 1;
                        }
                    }
                    KeyCode::Char('z') => {
                        *fullscreen = !*fullscreen;
                    }
                    KeyCode::Char('w') => {
                        *wrap = !*wrap;
                    }
                    KeyCode::Char('c') => {
                        let filtered: Vec<&str> = lines
                            .iter()
                            .filter(|l| fq.is_empty() || l.to_lowercase().contains(&fq))
                            .map(|l| l.as_str())
                            .collect();
                        let text = filtered.join("\n");
                        let msg = match target {
                            EventsTarget::Resource { kind, name, .. } => format!("Copied {} {} events", kind.kind, name),
                            EventsTarget::Cluster { .. } => format!("Copied {} cluster events", filtered.len()),
                        };
                        copy_to_clipboard(&text);
                        self.set_toast(msg, false);
                    }
                    KeyCode::Char('r') => {
                        *loading = true;
                        match target {
                            EventsTarget::Resource {
                                context,
                                kind,
                                namespace,
                                name,
                            } => {
                                k8s::spawn_resource_events(
                                    self.state.clone(),
                                    context.clone(),
                                    kind.clone(),
                                    namespace.clone(),
                                    name.clone(),
                                    self.tx.clone(),
                                );
                            }
                            EventsTarget::Cluster { contexts, namespace } => {
                                k8s::spawn_cluster_events(
                                    self.state.clone(),
                                    contexts.clone(),
                                    namespace.clone(),
                                    self.tx.clone(),
                                );
                            }
                        }
                    }
                    _ => {}
                }
            }
            Modal::YamlViewer {
                context,
                kind,
                namespace,
                name,
                raw_lines,
                managed_fields_lines,
                lines,
                mode,
                fullscreen,
                scroll,
                search_active,
                search_text,
                search_match,
                ..
            } => {
                if handle_viewer_search_key(key, lines, scroll, search_active, search_text, search_match) {
                    return;
                }
                match key.code {
                    KeyCode::Esc | KeyCode::Char('q') => self.modal = Modal::None,
                    KeyCode::Up | KeyCode::Char('k') => *scroll = scroll.saturating_sub(1),
                    KeyCode::Down | KeyCode::Char('j') => {
                        if *scroll + 1 < lines.len() {
                            *scroll += 1;
                        }
                    }
                    KeyCode::PageUp => *scroll = scroll.saturating_sub(20),
                    KeyCode::PageDown => {
                        if !lines.is_empty() {
                            *scroll = (*scroll + 20).min(lines.len() - 1);
                        }
                    }
                    KeyCode::Char('g') => *scroll = 0,
                    KeyCode::Char('G') => {
                        if !lines.is_empty() {
                            *scroll = lines.len() - 1;
                        }
                    }
                    KeyCode::Char('x') => {
                        *mode = if *mode == YamlViewMode::Decoded {
                            YamlViewMode::Raw
                        } else {
                            YamlViewMode::Decoded
                        };
                        *lines = yaml_lines_for_mode(raw_lines, *mode);
                        *scroll = if lines.is_empty() { 0 } else { (*scroll).min(lines.len() - 1) };
                        if !search_text.trim().is_empty() {
                            let mut unused_follow = false;
                            jump_log_search(lines, "", search_text, 0, true, search_match, scroll, &mut unused_follow);
                        }
                    }
                    KeyCode::Char('i') => {
                        *mode = if *mode == YamlViewMode::Interpreted {
                            YamlViewMode::Raw
                        } else {
                            YamlViewMode::Interpreted
                        };
                        *lines = yaml_lines_for_mode(raw_lines, *mode);
                        *scroll = if lines.is_empty() { 0 } else { (*scroll).min(lines.len() - 1) };
                        if !search_text.trim().is_empty() {
                            let mut unused_follow = false;
                            jump_log_search(lines, "", search_text, 0, true, search_match, scroll, &mut unused_follow);
                        }
                    }
                    KeyCode::Char('m') => {
                        *mode = if *mode == YamlViewMode::ManagedFields {
                            YamlViewMode::Raw
                        } else {
                            YamlViewMode::ManagedFields
                        };
                        *lines = if *mode == YamlViewMode::ManagedFields {
                            managed_fields_lines.clone()
                        } else {
                            yaml_lines_for_mode(raw_lines, *mode)
                        };
                        *scroll = if lines.is_empty() { 0 } else { (*scroll).min(lines.len() - 1) };
                        if !search_text.trim().is_empty() {
                            let mut unused_follow = false;
                            jump_log_search(lines, "", search_text, 0, true, search_match, scroll, &mut unused_follow);
                        }
                    }
                    KeyCode::Char('c') => {
                        let count = lines.len();
                        let content = lines.join("\n");
                        copy_to_clipboard(&content);
                        self.toast = Some((
                            format!("Copied {count} lines to clipboard"),
                            false,
                            std::time::Instant::now(),
                        ));
                    }
                    KeyCode::Char('z') => {
                        *fullscreen = !*fullscreen;
                    }
                    KeyCode::Char('E') => {
                        let yaml = raw_lines.join("\n");
                        self.pending_external = Some(PendingExternal::EditYaml {
                            context: context.clone(),
                            kind: kind.clone(),
                            namespace: namespace.clone(),
                            name: name.clone(),
                            yaml,
                        });
                    }
                    _ => {}
                }
            }
            Modal::LogsViewer {
                lines,
                fullscreen,
                scroll,
                follow,
                timestamps,
                wrap,
                filter_active,
                filter_text,
                search_active,
                search_text,
                search_match,
                container_picker,
                container,
                containers,
                ..
            } => {
                if let Some(sel) = container_picker {
                    let mut need_restart = false;
                    match key.code {
                        KeyCode::Esc | KeyCode::Char('c') => {
                            *container_picker = None;
                        }
                        KeyCode::Up | KeyCode::Char('k') => {
                            *sel = sel.saturating_sub(1);
                        }
                        KeyCode::Down | KeyCode::Char('j') => {
                            if *sel + 1 < containers.len() {
                                *sel += 1;
                            }
                        }
                        KeyCode::Enter => {
                            if let Some(chosen) = containers.get(*sel).cloned() {
                                *container = Some(chosen);
                                need_restart = true;
                            }
                            *container_picker = None;
                        }
                        KeyCode::Char(ch) if ('1'..='9').contains(&ch) => {
                            let idx = (ch as usize) - ('1' as usize);
                            if let Some(chosen) = containers.get(idx).cloned() {
                                *container = Some(chosen);
                                *container_picker = None;
                                need_restart = true;
                            }
                        }
                        _ => {}
                    }
                    if need_restart {
                        self.restart_logs_stream();
                    }
                    return;
                }
                if *filter_active {
                    match key.code {
                        KeyCode::Esc | KeyCode::Enter => {
                            *filter_active = false;
                        }
                        KeyCode::Backspace => {
                            filter_text.pop();
                            *search_match = None;
                            if !*follow {
                                *scroll = 0;
                            }
                        }
                        KeyCode::Char(ch) if !key.modifiers.intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) => {
                            filter_text.push(ch);
                            *search_match = None;
                            if !*follow {
                                *scroll = 0;
                            }
                        }
                        _ => {}
                    }
                    return;
                }
                if *search_active {
                    match key.code {
                        KeyCode::Esc | KeyCode::Enter => {
                            *search_active = false;
                        }
                        KeyCode::Backspace => {
                            search_text.pop();
                            jump_log_search(lines, filter_text, search_text, *scroll, true, search_match, scroll, follow);
                        }
                        KeyCode::Char(ch) if !key.modifiers.intersects(KeyModifiers::CONTROL | KeyModifiers::ALT) => {
                            search_text.push(ch);
                            jump_log_search(lines, filter_text, search_text, *scroll, true, search_match, scroll, follow);
                        }
                        _ => {}
                    }
                    return;
                }
                let visible_len = if filter_text.trim().is_empty() {
                    lines.len()
                } else {
                    let q = filter_text.trim().to_lowercase();
                    lines.iter().filter(|l| l.to_lowercase().contains(&q)).count()
                };
                let mut need_restart = false;
                match key.code {
                    KeyCode::Esc => {
                        if !search_text.is_empty() {
                            search_text.clear();
                            *search_match = None;
                            return;
                        }
                        if !filter_text.is_empty() {
                            filter_text.clear();
                            *search_match = None;
                            if !*follow {
                                *scroll = 0;
                            }
                            return;
                        }
                        if let Some(h) = self.log_handle.take() {
                            h.abort();
                        }
                        self.modal = Modal::None;
                        return;
                    }
                    KeyCode::Char('q') => {
                        if let Some(h) = self.log_handle.take() {
                            h.abort();
                        }
                        self.modal = Modal::None;
                        return;
                    }
                    KeyCode::Char('/') => {
                        *filter_active = true;
                    }
                    KeyCode::Char('s') => {
                        *search_active = true;
                    }
                    KeyCode::Char('f') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        *search_active = true;
                    }
                    KeyCode::Char('n') if !search_text.trim().is_empty() => {
                        let from = search_match.map(|i| i + 1).unwrap_or(*scroll);
                        jump_log_search(lines, filter_text, search_text, from, true, search_match, scroll, follow);
                    }
                    KeyCode::Char('N') if !search_text.trim().is_empty() => {
                        let from = search_match.unwrap_or(*scroll);
                        jump_log_search(lines, filter_text, search_text, from, false, search_match, scroll, follow);
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        *follow = false;
                        *scroll = scroll.saturating_sub(1);
                    }
                    KeyCode::Down | KeyCode::Char('j') => {
                        if *scroll + 1 < visible_len {
                            *scroll += 1;
                        }
                    }
                    KeyCode::PageUp => {
                        *follow = false;
                        *scroll = scroll.saturating_sub(20);
                    }
                    KeyCode::PageDown => {
                        if visible_len > 0 {
                            *scroll = (*scroll + 20).min(visible_len - 1);
                        }
                    }
                    KeyCode::Char('g') => {
                        *follow = false;
                        *scroll = 0;
                    }
                    KeyCode::Char('G') => {
                        *follow = true;
                        *scroll = visible_len.saturating_sub(1);
                    }
                    KeyCode::Char('f') => {
                        *follow = !*follow;
                        if *follow {
                            *scroll = visible_len.saturating_sub(1);
                        }
                    }
                    KeyCode::Char('z') => {
                        *fullscreen = !*fullscreen;
                    }
                    KeyCode::Char('w') => {
                        *wrap = !*wrap;
                    }
                    KeyCode::Char('t') => {
                        *timestamps = !*timestamps;
                        need_restart = true;
                    }
                    KeyCode::Char('c') => {
                        if containers.len() > 1 {
                            let idx = container
                                .as_ref()
                                .and_then(|c| containers.iter().position(|x| x == c))
                                .unwrap_or(0);
                            *container_picker = Some(idx);
                        }
                    }
                    _ => {}
                }
                if need_restart {
                    self.restart_logs_stream();
                }
            }
            Modal::Confirm { kind, typed } => {
                let requires_name = matches!(
                    kind,
                    ConfirmKind::Delete { is_prod: true, .. } | ConfirmKind::DeleteMany { is_prod: true, .. }
                );
                match key.code {
                    KeyCode::Esc => self.modal = Modal::None,
                    KeyCode::Backspace if requires_name => {
                        typed.pop();
                    }
                    KeyCode::Char(ch) if requires_name => {
                        typed.push(ch);
                    }
                    KeyCode::Char('y') | KeyCode::Char('Y') if !requires_name => {
                        let k = kind.clone();
                        self.modal = Modal::None;
                        self.execute_confirm(k);
                    }
                    KeyCode::Enter => {
                        match kind {
                            ConfirmKind::Delete { is_prod: true, name, .. } if typed != name => return,
                            ConfirmKind::DeleteMany { is_prod: true, .. } if typed != "DELETE" => return,
                            _ => {}
                        }
                        let k = kind.clone();
                        self.modal = Modal::None;
                        self.execute_confirm(k);
                    }
                    _ => {}
                }
            }
            Modal::ScalePrompt {
                context,
                kind,
                namespace,
                name,
                input,
            } => match key.code {
                KeyCode::Esc => self.modal = Modal::None,
                KeyCode::Backspace => {
                    input.pop();
                }
                KeyCode::Char(ch) if ch.is_ascii_digit() => {
                    input.push(ch);
                }
                KeyCode::Enter => {
                    if let Ok(replicas) = input.parse::<i32>() {
                        let (ctx, k, ns, nm) =
                            (context.clone(), kind.clone(), namespace.clone(), name.clone());
                        self.modal = Modal::None;
                        k8s::spawn_scale(self.state.clone(), ctx, k, ns, nm, replicas, self.tx.clone());
                    }
                }
                _ => {}
            },
            Modal::ResizePrompt {
                context,
                namespace,
                pod,
                containers,
                selected_container,
                active_field,
                loading,
                ..
            } => {
                if *loading || containers.is_empty() {
                    if matches!(key.code, KeyCode::Esc) {
                        self.modal = Modal::None;
                    }
                    return;
                }
                match key.code {
                    KeyCode::Esc => self.modal = Modal::None,
                    KeyCode::Up | KeyCode::BackTab => {
                        *active_field = (*active_field + 3) % 4;
                    }
                    KeyCode::Down | KeyCode::Tab => {
                        *active_field = (*active_field + 1) % 4;
                    }
                    KeyCode::Left if containers.len() > 1 => {
                        *selected_container = (*selected_container + containers.len() - 1) % containers.len();
                    }
                    KeyCode::Right if containers.len() > 1 => {
                        *selected_container = (*selected_container + 1) % containers.len();
                    }
                    KeyCode::Backspace => {
                        if let Some(c) = containers.get_mut(*selected_container) {
                            let s = match *active_field {
                                0 => &mut c.cpu_req,
                                1 => &mut c.mem_req,
                                2 => &mut c.cpu_lim,
                                _ => &mut c.mem_lim,
                            };
                            s.pop();
                        }
                    }
                    KeyCode::Char(ch) if ch.is_ascii_alphanumeric() || ch == '.' => {
                        if let Some(c) = containers.get_mut(*selected_container) {
                            let s = match *active_field {
                                0 => &mut c.cpu_req,
                                1 => &mut c.mem_req,
                                2 => &mut c.cpu_lim,
                                _ => &mut c.mem_lim,
                            };
                            s.push(ch);
                        }
                    }
                    KeyCode::Enter => {
                        if let Some(c) = containers.get(*selected_container).cloned() {
                            let (ctx, ns, p) = (context.clone(), namespace.clone(), pod.clone());
                            self.modal = Modal::None;
                            k8s::spawn_pod_resize(self.state.clone(), ctx, ns, p, c, self.tx.clone());
                        }
                    }
                    _ => {}
                }
            }
            Modal::EnvPicker { context, selected } => match key.code {
                KeyCode::Esc | KeyCode::Char('q') => self.modal = Modal::None,
                KeyCode::Up | KeyCode::Char('k') => *selected = selected.saturating_sub(1),
                KeyCode::Down | KeyCode::Char('j') => {
                    if *selected + 1 < EnvChoice::ALL.len() {
                        *selected += 1;
                    }
                }
                KeyCode::Enter => {
                    let ctx = context.clone();
                    let choice = EnvChoice::ALL.get(*selected).copied().unwrap_or(EnvChoice::Auto);
                    self.modal = Modal::None;
                    self.set_context_env(&ctx, choice);
                }
                _ => {}
            },
            Modal::ContainerPicker {
                context,
                namespace,
                pod,
                purpose,
                containers,
                selected,
                loading,
            } => {
                let mut launch: Option<(ContainerPurpose, String, String, String, Option<String>, Vec<String>)> = None;
                match key.code {
                    KeyCode::Esc | KeyCode::Char('q') => {
                        self.modal = Modal::None;
                        return;
                    }
                    KeyCode::Up | KeyCode::Char('k') if !*loading && !containers.is_empty() => {
                        *selected = selected.saturating_sub(1);
                    }
                    KeyCode::Down | KeyCode::Char('j') if !*loading && !containers.is_empty() => {
                        if *selected + 1 < containers.len() {
                            *selected += 1;
                        }
                    }
                    KeyCode::Enter if !*loading && !containers.is_empty() => {
                        if let Some(chosen) = containers.get(*selected).cloned() {
                            launch = Some((
                                *purpose,
                                context.clone(),
                                namespace.clone(),
                                pod.clone(),
                                Some(chosen),
                                containers.clone(),
                            ));
                        }
                    }
                    KeyCode::Char(ch) if !*loading && ('1'..='9').contains(&ch) => {
                        let idx = (ch as usize) - ('1' as usize);
                        if let Some(chosen) = containers.get(idx).cloned() {
                            launch = Some((
                                *purpose,
                                context.clone(),
                                namespace.clone(),
                                pod.clone(),
                                Some(chosen),
                                containers.clone(),
                            ));
                        }
                    }
                    _ => {}
                }
                if let Some((p, ctx, ns, pod_name, chosen, all)) = launch {
                    self.launch_container_purpose(p, ctx, ns, pod_name, chosen, all);
                }
            }
            Modal::PodPicker {
                context,
                namespace,
                purpose,
                pods,
                selected,
                loading,
                ..
            } => {
                let mut launch: Option<(PodPurpose, String, String, String)> = None;
                match key.code {
                    KeyCode::Esc | KeyCode::Char('q') => {
                        self.modal = Modal::None;
                        return;
                    }
                    KeyCode::Up | KeyCode::Char('k') if !*loading && !pods.is_empty() => {
                        *selected = selected.saturating_sub(1);
                    }
                    KeyCode::Down | KeyCode::Char('j') if !*loading && !pods.is_empty() => {
                        if *selected + 1 < pods.len() {
                            *selected += 1;
                        }
                    }
                    KeyCode::Char('g') if !*loading && !pods.is_empty() => {
                        *selected = 0;
                    }
                    KeyCode::Char('G') if !*loading && !pods.is_empty() => {
                        *selected = pods.len() - 1;
                    }
                    KeyCode::Enter if !*loading && !pods.is_empty() => {
                        if let Some(chosen) = pods.get(*selected) {
                            launch = Some((*purpose, context.clone(), namespace.clone(), chosen.name.clone()));
                        }
                    }
                    KeyCode::Char(ch) if !*loading && ('1'..='9').contains(&ch) => {
                        let idx = (ch as usize) - ('1' as usize);
                        if let Some(chosen) = pods.get(idx) {
                            launch = Some((*purpose, context.clone(), namespace.clone(), chosen.name.clone()));
                        }
                    }
                    _ => {}
                }
                if let Some((p, ctx, ns, pod_name)) = launch {
                    self.launch_pod_purpose(p, ctx, ns, pod_name);
                }
            }
            Modal::RevisionHistory {
                revisions,
                selected,
                diff_scroll,
                focus_diff,
                show_full,
                loading,
                ..
            } => match key.code {
                KeyCode::Esc | KeyCode::Char('q') => self.modal = Modal::None,
                KeyCode::Tab if !*loading && !revisions.is_empty() => {
                    *focus_diff = !*focus_diff;
                }
                KeyCode::Right | KeyCode::Char('l') if !*loading && !revisions.is_empty() => {
                    *focus_diff = true;
                }
                KeyCode::Left | KeyCode::Char('h') if !*loading && !revisions.is_empty() => {
                    *focus_diff = false;
                }
                KeyCode::Up | KeyCode::Char('k') if !*loading && !revisions.is_empty() => {
                    if *focus_diff {
                        *diff_scroll = diff_scroll.saturating_sub(1);
                    } else {
                        *selected = selected.saturating_sub(1);
                        *diff_scroll = 0;
                    }
                }
                KeyCode::Down | KeyCode::Char('j') if !*loading && !revisions.is_empty() => {
                    if *focus_diff {
                        *diff_scroll = diff_scroll.saturating_add(1);
                    } else if *selected + 1 < revisions.len() {
                        *selected += 1;
                        *diff_scroll = 0;
                    }
                }
                KeyCode::Char('g') if !*loading && !revisions.is_empty() => {
                    if *focus_diff {
                        *diff_scroll = 0;
                    } else {
                        *selected = 0;
                        *diff_scroll = 0;
                    }
                }
                KeyCode::Char('G') if !*loading && !revisions.is_empty() => {
                    if *focus_diff {
                        *diff_scroll = usize::MAX;
                    } else {
                        *selected = revisions.len() - 1;
                        *diff_scroll = 0;
                    }
                }
                KeyCode::Char('K') => {
                    *diff_scroll = diff_scroll.saturating_sub(3);
                }
                KeyCode::Char('J') => {
                    *diff_scroll = diff_scroll.saturating_add(3);
                }
                KeyCode::PageUp => {
                    *diff_scroll = diff_scroll.saturating_sub(10);
                }
                KeyCode::PageDown => {
                    *diff_scroll = diff_scroll.saturating_add(10);
                }
                KeyCode::Char('f') | KeyCode::Enter if !*loading && !revisions.is_empty() => {
                    *show_full = !*show_full;
                    *diff_scroll = 0;
                }
                KeyCode::Char('c') if !*loading && !revisions.is_empty() => {
                    if let Some(cur) = revisions.get(*selected) {
                        let text = if *show_full {
                            cur.yaml.clone()
                        } else {
                            let new_lines: Vec<String> = cur.yaml.lines().map(ToString::to_string).collect();
                            let old_lines: Vec<String> = revisions
                                .get(*selected + 1)
                                .map(|prev| prev.yaml.lines().map(ToString::to_string).collect())
                                .unwrap_or_default();
                            compute_line_diff(&old_lines, &new_lines)
                                .into_iter()
                                .map(|d| match d {
                                    DiffLine::Context(s) => format!("  {s}"),
                                    DiffLine::Added(s) => format!("+ {s}"),
                                    DiffLine::Removed(s) => format!("- {s}"),
                                })
                                .collect::<Vec<_>>()
                                .join("\n")
                        };
                        copy_to_clipboard(&text);
                        self.set_toast("Copied revision diff/YAML to clipboard", false);
                    }
                }
                _ => {}
            },
            Modal::DebugPrompt {
                context,
                namespace,
                name,
                is_node,
                selected_preset,
                custom_image,
                containers,
                selected_target,
                focus_target,
            } => match key.code {
                KeyCode::Esc => self.modal = Modal::None,
                KeyCode::Tab if !*is_node => *focus_target = !*focus_target,
                KeyCode::Up => {
                    if *focus_target {
                        *selected_target = selected_target.saturating_sub(1);
                    } else {
                        *selected_preset = selected_preset.saturating_sub(1);
                    }
                }
                KeyCode::Down => {
                    if *focus_target {
                        if *selected_target < containers.len() {
                            *selected_target += 1;
                        }
                    } else if *selected_preset < DEBUG_IMAGES.len() {
                        *selected_preset += 1;
                    }
                }
                KeyCode::Char('k') if *focus_target || *selected_preset < DEBUG_IMAGES.len() => {
                    if *focus_target {
                        *selected_target = selected_target.saturating_sub(1);
                    } else {
                        *selected_preset = selected_preset.saturating_sub(1);
                    }
                }
                KeyCode::Char('j') if *focus_target || *selected_preset < DEBUG_IMAGES.len() => {
                    if *focus_target {
                        if *selected_target < containers.len() {
                            *selected_target += 1;
                        }
                    } else if *selected_preset < DEBUG_IMAGES.len() {
                        *selected_preset += 1;
                    }
                }
                KeyCode::Backspace if !*focus_target && *selected_preset == DEBUG_IMAGES.len() => {
                    custom_image.pop();
                }
                KeyCode::Char(ch) if !*focus_target && *selected_preset == DEBUG_IMAGES.len() => {
                    custom_image.push(ch);
                }
                KeyCode::Enter => {
                    let image = DEBUG_IMAGES
                        .get(*selected_preset)
                        .map(|s| (*s).to_string())
                        .unwrap_or_else(|| custom_image.trim().to_string());
                    if image.is_empty() {
                        return;
                    }
                    let tgt = if !*is_node && *selected_target > 0 {
                        containers.get(*selected_target - 1).cloned()
                    } else {
                        None
                    };
                    self.pending_external = Some(PendingExternal::Debug {
                        context: context.clone(),
                        namespace: namespace.clone(),
                        name: name.clone(),
                        is_node: *is_node,
                        image,
                        target: tgt,
                    });
                    self.modal = Modal::None;
                }
                _ => {}
            },
            Modal::SshPrompt {
                addresses,
                selected,
                custom_target,
                user,
                extra_args,
                focus_field,
                ..
            } => match key.code {
                KeyCode::Esc => self.modal = Modal::None,
                KeyCode::Tab => *focus_field = (*focus_field + 1) % 3,
                KeyCode::BackTab => *focus_field = (*focus_field + 2) % 3,
                KeyCode::Up if *focus_field == 0 => {
                    *selected = selected.saturating_sub(1);
                }
                KeyCode::Down if *focus_field == 0 => {
                    if *selected < addresses.len() {
                        *selected += 1;
                    }
                }
                KeyCode::Char('k') if *focus_field == 0 && *selected < addresses.len() => {
                    *selected = selected.saturating_sub(1);
                }
                KeyCode::Char('j') if *focus_field == 0 && *selected < addresses.len() => {
                    if *selected < addresses.len() {
                        *selected += 1;
                    }
                }
                KeyCode::Backspace => match *focus_field {
                    0 if *selected == addresses.len() => {
                        custom_target.pop();
                    }
                    1 => {
                        user.pop();
                    }
                    2 => {
                        extra_args.pop();
                    }
                    _ => {}
                },
                KeyCode::Char(ch) => match *focus_field {
                    0 if *selected == addresses.len() => {
                        custom_target.push(ch);
                    }
                    1 => {
                        user.push(ch);
                    }
                    2 => {
                        extra_args.push(ch);
                    }
                    _ => {}
                },
                KeyCode::Enter => {
                    let raw_target = addresses
                        .get(*selected)
                        .map(|a| a.address.clone())
                        .unwrap_or_else(|| custom_target.trim().to_string());
                    if raw_target.is_empty() {
                        return;
                    }
                    let u = user.trim();
                    let target = if !u.is_empty() && !raw_target.contains('@') {
                        format!("{u}@{raw_target}")
                    } else {
                        raw_target
                    };
                    let args = extra_args
                        .split_whitespace()
                        .map(str::to_string)
                        .collect();
                    self.pending_external = Some(PendingExternal::Ssh { target, args });
                    self.modal = Modal::None;
                }
                _ => {}
            },
            Modal::PortForwardPrompt {
                context,
                namespace,
                kind,
                name,
                input,
                ports,
                selected_port,
                active,
                selected_active,
                focus_active,
                ..
            } => match key.code {
                KeyCode::Esc => self.modal = Modal::None,
                KeyCode::Tab => {
                    if !active.is_empty() {
                        *focus_active = !*focus_active;
                    }
                }
                KeyCode::Up => {
                    if *focus_active {
                        *selected_active = selected_active.saturating_sub(1);
                    } else {
                        *selected_port = selected_port.saturating_sub(1);
                    }
                }
                KeyCode::Down => {
                    if *focus_active {
                        if *selected_active + 1 < active.len() {
                            *selected_active += 1;
                        }
                    } else if *selected_port + 1 < ports.len() {
                        *selected_port += 1;
                    }
                }
                KeyCode::Delete => {
                    if let Some(f) = active.get(*selected_active).cloned() {
                        k8s::stop_port_forward(&self.state, f.id);
                        *active = k8s::list_port_forwards(&self.state);
                        if !active.is_empty() {
                            *selected_active = (*selected_active).min(active.len() - 1);
                        } else {
                            *selected_active = 0;
                            *focus_active = false;
                        }
                        self.set_toast(
                            format!("Stopped forward localhost:{}", f.local_port),
                            false,
                        );
                    }
                }
                KeyCode::Backspace => {
                    input.pop();
                }
                KeyCode::Char(ch) if ch.is_ascii_digit() || matches!(ch, ':' | '.' | '[' | ']') => {
                    input.push(ch);
                }
                KeyCode::Enter => {
                    let default_remote = ports.get(*selected_port).map(|p| p.port);
                    match parse_port_forward_input(input, default_remote) {
                        Ok(target) => {
                            let (ctx, ns, k, nm) = (
                                context.clone(),
                                namespace.clone(),
                                kind.clone(),
                                name.clone(),
                            );
                            self.modal = Modal::None;
                            k8s::spawn_port_forward(
                                self.state.clone(),
                                ctx,
                                ns,
                                k,
                                nm,
                                target.remote_port,
                                target.local_port,
                                target.bind_addr,
                                self.tx.clone(),
                            );
                        }
                        Err(e) => self.set_toast(e, true),
                    }
                }
                _ => {}
            },
        }
    }

    fn execute_confirm(&mut self, kind: ConfirmKind) {
        match kind {
            ConfirmKind::Delete {
                context,
                kind,
                namespace,
                name,
                ..
            } => {
                self.clear_row_selection();
                k8s::spawn_delete(self.state.clone(), context, kind, namespace, name, self.tx.clone());
            }
            ConfirmKind::DeleteMany { items, .. } => {
                let count = items.len();
                let plural = items
                    .first()
                    .map(|i| i.kind.plural.clone())
                    .unwrap_or_else(|| "resources".into());
                for item in items {
                    k8s::spawn_delete(
                        self.state.clone(),
                        item.context,
                        item.kind,
                        item.namespace,
                        item.name,
                        self.tx.clone(),
                    );
                }
                self.clear_row_selection();
                self.set_toast(format!("Deleting {count} {plural}..."), false);
            }
            ConfirmKind::Restart {
                context,
                kind,
                namespace,
                name,
            } => {
                self.clear_row_selection();
                k8s::spawn_restart(self.state.clone(), context, kind, namespace, name, self.tx.clone());
            }
            ConfirmKind::RestartMany { items } => {
                let count = items.len();
                let plural = items
                    .first()
                    .map(|i| i.kind.plural.clone())
                    .unwrap_or_else(|| "resources".into());
                for item in items {
                    k8s::spawn_restart(
                        self.state.clone(),
                        item.context,
                        item.kind,
                        item.namespace,
                        item.name,
                        self.tx.clone(),
                    );
                }
                self.clear_row_selection();
                self.set_toast(format!("Restarting {count} {plural}..."), false);
            }
            ConfirmKind::Cordon {
                context,
                name,
                cordon,
            } => k8s::spawn_cordon(self.state.clone(), context, name, cordon, self.tx.clone()),
            ConfirmKind::SuspendCronJob {
                context,
                namespace,
                name,
                suspend,
            } => k8s::spawn_suspend_cronjob(
                self.state.clone(),
                context,
                namespace,
                name,
                suspend,
                self.tx.clone(),
            ),
            ConfirmKind::TriggerCronJob {
                context,
                namespace,
                name,
            } => k8s::spawn_trigger_cronjob(
                self.state.clone(),
                context,
                namespace,
                name,
                self.tx.clone(),
            ),
        }
    }
}

fn handle_viewer_search_key(
    key: KeyEvent,
    lines: &[String],
    scroll: &mut usize,
    search_active: &mut bool,
    search_text: &mut String,
    search_match: &mut Option<usize>,
) -> bool {
    if *search_active {
        match key.code {
            KeyCode::Esc => {
                *search_active = false;
                search_text.clear();
                *search_match = None;
            }
            KeyCode::Enter => {
                *search_active = false;
            }
            KeyCode::Backspace => {
                search_text.pop();
                let mut unused_follow = false;
                jump_log_search(lines, "", search_text, *scroll, true, search_match, scroll, &mut unused_follow);
            }
            KeyCode::Char(ch) => {
                search_text.push(ch);
                let mut unused_follow = false;
                jump_log_search(lines, "", search_text, *scroll, true, search_match, scroll, &mut unused_follow);
            }
            _ => {}
        }
        return true;
    }
    match key.code {
        KeyCode::Esc if !search_text.is_empty() => {
            search_text.clear();
            *search_match = None;
            true
        }
        KeyCode::Char('/') => {
            *search_active = true;
            true
        }
        KeyCode::Char('f') if key.modifiers.contains(KeyModifiers::CONTROL) => {
            *search_active = true;
            true
        }
        KeyCode::Char('n') if !search_text.trim().is_empty() => {
            let from = search_match.map(|i| i + 1).unwrap_or(*scroll);
            let mut unused_follow = false;
            jump_log_search(lines, "", search_text, from, true, search_match, scroll, &mut unused_follow);
            true
        }
        KeyCode::Char('N') if !search_text.trim().is_empty() => {
            let from = search_match.unwrap_or(*scroll);
            let mut unused_follow = false;
            jump_log_search(lines, "", search_text, from, false, search_match, scroll, &mut unused_follow);
            true
        }
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn jump_log_search(
    lines: &[String],
    filter_text: &str,
    search_text: &str,
    from: usize,
    forward: bool,
    search_match: &mut Option<usize>,
    scroll: &mut usize,
    follow: &mut bool,
) {
    let sq = search_text.trim().to_lowercase();
    if sq.is_empty() {
        *search_match = None;
        return;
    }
    let fq = filter_text.trim().to_lowercase();
    let matches: Vec<usize> = lines
        .iter()
        .filter(|l| fq.is_empty() || l.to_lowercase().contains(&fq))
        .enumerate()
        .filter(|(_, l)| l.to_lowercase().contains(&sq))
        .map(|(i, _)| i)
        .collect();
    if matches.is_empty() {
        *search_match = None;
        return;
    }
    let target = if forward {
        matches.iter().copied().find(|&i| i >= from).unwrap_or(matches[0])
    } else {
        matches
            .iter()
            .copied()
            .rfind(|&i| i < from)
            .unwrap_or(*matches.last().unwrap())
    };
    *search_match = Some(target);
    *follow = false;
    *scroll = target;
}

/// Strips ANSI escape sequences and control characters, and expands tabs so raw pod log
/// lines cannot move the terminal cursor or leave stale characters behind in ratatui.
fn sanitize_log_line(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    for ch in chars.by_ref() {
                        if ('@'..='~').contains(&ch) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    while let Some(ch) = chars.next() {
                        if ch == '\x07' {
                            break;
                        }
                        if ch == '\x1b' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(_) => {
                    chars.next();
                }
                None => {}
            }
        } else if c == '\t' {
            out.push_str("    ");
        } else if !c.is_control() {
            out.push(c);
        }
    }
    out
}

pub fn is_row_non_running(kind: &KindRef, row: &Row) -> bool {
    match kind.kind.as_str() {
        "Pod" | "Job" => row
            .cells
            .get(1)
            .map(|s| !s.trim().is_empty() && !s.trim().eq_ignore_ascii_case("Running"))
            .unwrap_or(false),
        "Deployment" | "StatefulSet" => row
            .cells
            .first()
            .and_then(|s| s.split('/').next())
            .and_then(|n| n.trim().parse::<u64>().ok())
            .is_some_and(|ready| ready == 0),
        "DaemonSet" | "ReplicaSet" => {
            let current_zero = row
                .cells
                .get(1)
                .and_then(|s| s.trim().parse::<u64>().ok())
                .is_some_and(|n| n == 0);
            let ready_zero = row
                .cells
                .get(2)
                .and_then(|s| s.trim().parse::<u64>().ok())
                .is_some_and(|n| n == 0);
            current_zero && ready_zero
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    fn test_app() -> App {
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let id = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("steerglass-tui-unit-test-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = Arc::new(AppState::new(dir.join("settings.json")));
        let (tx, _rx) = mpsc::unbounded_channel();
        App::new(state, tx, None)
    }

    fn sample_row(uid: &str, name: &str, ns: &str, health: Health, cells: Vec<&str>) -> Row {
        Row {
            uid: uid.into(),
            name: name.into(),
            namespace: Some(ns.into()),
            created: None,
            cells: cells.into_iter().map(String::from).collect(),
            health,
            last_restart: None,
        }
    }

    #[tokio::test]
    async fn filters_rows_by_status_and_text() {
        let mut app = test_app();
        app.selected_contexts = vec!["prod-us".into(), "staging-eu".into()];

        let mut prod_map = HashMap::new();
        prod_map.insert(
            "1".into(),
            sample_row("1", "api-1", "default", Health::Ok, vec!["1/1", "Running"]),
        );
        prod_map.insert(
            "2".into(),
            sample_row("2", "worker-1", "jobs", Health::Error, vec!["0/1", "CrashLoopBackOff"]),
        );

        let mut stg_map = HashMap::new();
        stg_map.insert(
            "3".into(),
            sample_row("3", "web-1", "default", Health::Warn, vec!["0/1", "Pending"]),
        );

        app.rows_by_ctx.insert("prod-us".into(), prod_map);
        app.rows_by_ctx.insert("staging-eu".into(), stg_map);

        assert_eq!(app.filtered_rows().len(), 3);

        app.filter_text = "status:bad".into();
        let bad = app.filtered_rows();
        assert_eq!(bad.len(), 2);
        assert!(bad.iter().all(|r| r.row.health != Health::Ok));

        app.filter_text = "status:error".into();
        let errs = app.filtered_rows();
        assert_eq!(errs.len(), 1);
        assert_eq!(errs[0].row.name, "worker-1");

        app.filter_text = "staging-eu".into();
        let stg = app.filtered_rows();
        assert_eq!(stg.len(), 1);
        assert_eq!(stg[0].row.name, "web-1");
    }

    #[tokio::test]
    async fn prod_delete_requires_exact_name() {
        let mut app = test_app();
        app.modal = Modal::Confirm {
            kind: ConfirmKind::Delete {
                context: "prod-us".into(),
                kind: k8s::builtin_kinds().into_iter().next().unwrap(),
                namespace: Some("default".into()),
                name: "my-pod".into(),
                is_prod: true,
            },
            typed: "my-po".into(),
        };

        // Pressing Enter before typing full name keeps modal open.
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(app.modal, Modal::Confirm { .. }));

        // Typing the final character and pressing Enter submits.
        app.handle_key(KeyEvent::from(KeyCode::Char('d')));
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(app.modal, Modal::None));
    }

    #[tokio::test]
    async fn initial_context_opens_single_cluster_with_multiple_contexts() {
        let state = Arc::new(AppState::new(
            std::env::temp_dir().join("steerglass-tui-unit-test/settings.json"),
        ));
        {
            let mut report = state.report.write();
            report.contexts = vec![
                crate::core::kubeconfig::ContextInfo {
                    name: "ctx-a".into(),
                    cluster: "cluster-a".into(),
                    user: Some("user-a".into()),
                    namespace: None,
                    server: None,
                    source: "test".into(),
                    is_current: true,
                },
                crate::core::kubeconfig::ContextInfo {
                    name: "ctx-b".into(),
                    cluster: "cluster-b".into(),
                    user: Some("user-b".into()),
                    namespace: None,
                    server: None,
                    source: "test".into(),
                    is_current: false,
                },
            ];
        }
        let (tx, _rx) = mpsc::unbounded_channel();
        let app = App::new(state.clone(), tx.clone(), Some("ctx-b".into()));
        assert_eq!(app.screen, Screen::Resources);
        assert_eq!(app.selected_contexts, vec!["ctx-b".to_string()]);
        assert_eq!(app.sidebar_cursor, 2);

        let app_missing = App::new(state, tx, Some("nonexistent".into()));
        assert_eq!(app_missing.screen, Screen::Overview);
        assert!(matches!(app_missing.toast, Some((_, true, _))));
    }

    #[tokio::test]
    async fn reorder_contexts_persists_and_updates_numeric_shortcuts() {
        let dir = std::env::temp_dir().join("steerglass-tui-reorder-test");
        let _ = std::fs::remove_dir_all(&dir);
        let settings_path = dir.join("settings.json");
        let state = Arc::new(AppState::new(settings_path.clone()));
        {
            let mut report = state.report.write();
            report.contexts = vec![
                crate::core::kubeconfig::ContextInfo {
                    name: "abb".into(),
                    cluster: "cluster-a".into(),
                    user: None,
                    namespace: None,
                    server: None,
                    source: "test".into(),
                    is_current: true,
                },
                crate::core::kubeconfig::ContextInfo {
                    name: "internal".into(),
                    cluster: "cluster-b".into(),
                    user: None,
                    namespace: None,
                    server: None,
                    source: "test".into(),
                    is_current: false,
                },
            ];
        }
        let (tx, _rx) = mpsc::unbounded_channel();
        let mut app = App::new(state.clone(), tx.clone(), None);
        app.focus = Focus::Sidebar;
        app.sidebar_cursor = 2; // "internal"

        // Move "internal" up to slot 1
        app.handle_key(KeyEvent::from(KeyCode::Char('K')));
        assert_eq!(app.contexts[0].name, "internal");
        assert_eq!(app.contexts[1].name, "abb");
        assert_eq!(app.sidebar_cursor, 1);

        // Pressing '1' now opens "internal"
        app.handle_key(KeyEvent::from(KeyCode::Char('1')));
        assert_eq!(app.selected_contexts, vec!["internal".to_string()]);

        // Persisted order is restored in a fresh AppState
        let state2 = Arc::new(AppState::new(settings_path));
        {
            let mut report = state2.report.write();
            report.contexts = app.contexts.clone();
            report.contexts.reverse(); // simulate original kubeconfig order
        }
        let app2 = App::new(state2, tx, None);
        assert_eq!(app2.contexts[0].name, "internal");
        assert_eq!(app2.contexts[1].name, "abb");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ctrl_z_requests_suspend() {
        let mut app = test_app();
        app.handle_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::CONTROL));
        assert!(matches!(app.pending_external, Some(PendingExternal::Suspend)));
    }

    #[tokio::test]
    async fn shift_a_cycles_age_sort_newest_oldest_name() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["ctx".into()];

        let mut map = HashMap::new();
        let mut older = sample_row("1", "alpha", "default", Health::Ok, vec![]);
        older.created = Some("2026-11-26T10:00:00Z".into());
        let mut newer = sample_row("2", "zeta", "default", Health::Ok, vec![]);
        newer.created = Some("2026-11-26T12:00:00Z".into());
        let no_ts = sample_row("3", "beta", "default", Health::Ok, vec![]);
        map.insert("1".into(), older);
        map.insert("2".into(), newer);
        map.insert("3".into(), no_ts);
        app.rows_by_ctx.insert("ctx".into(), map);

        // Default: alphabetical by name
        let names: Vec<_> = app.filtered_rows().into_iter().map(|r| r.row.name).collect();
        assert_eq!(names, vec!["alpha", "beta", "zeta"]);

        // First Shift+A: newest first, missing timestamp last
        app.handle_key(KeyEvent::from(KeyCode::Char('A')));
        let names: Vec<_> = app.filtered_rows().into_iter().map(|r| r.row.name).collect();
        assert_eq!(names, vec!["zeta", "alpha", "beta"]);

        // Second Shift+A: oldest first, missing timestamp last
        app.handle_key(KeyEvent::from(KeyCode::Char('A')));
        let names: Vec<_> = app.filtered_rows().into_iter().map(|r| r.row.name).collect();
        assert_eq!(names, vec!["alpha", "zeta", "beta"]);

        // Third Shift+A: back to name order
        app.handle_key(KeyEvent::from(KeyCode::Char('A')));
        let names: Vec<_> = app.filtered_rows().into_iter().map(|r| r.row.name).collect();
        assert_eq!(names, vec!["alpha", "beta", "zeta"]);
    }

    #[tokio::test]
    async fn env_picker_changes_classification_persists_and_updates_prod_guard() {
        let dir = std::env::temp_dir().join("steerglass-tui-env-test");
        let _ = std::fs::remove_dir_all(&dir);
        let settings_path = dir.join("settings.json");

        let state = Arc::new(AppState::new(settings_path.clone()));
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut app = App::new(state, tx, None);
        app.contexts = vec![
            ContextInfo {
                name: "my-cluster".into(),
                cluster: "c1".into(),
                user: None,
                namespace: None,
                server: None,
                source: "kubeconfig".into(),
                is_current: true,
            },
            ContextInfo {
                name: "api-prod".into(),
                cluster: "c2".into(),
                user: None,
                namespace: None,
                server: None,
                source: "kubeconfig".into(),
                is_current: false,
            },
        ];
        app.screen = Screen::Overview;
        app.focus = Focus::Main;
        app.overview_pane = OverviewPane::Clusters;
        app.overview_cluster_cursor = 0;

        assert_eq!(app.context_env("my-cluster"), None);
        assert_eq!(app.context_env("api-prod"), Some(Env::Prod));

        // Press 'e' on "my-cluster" -> opens EnvPicker, select PROD (index 1), press Enter.
        app.handle_key(KeyEvent::from(KeyCode::Char('e')));
        assert!(matches!(app.modal, Modal::EnvPicker { ref context, selected: 0 } if context == "my-cluster"));
        app.handle_key(KeyEvent::from(KeyCode::Down));
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(app.modal, Modal::None));
        assert_eq!(app.context_env("my-cluster"), Some(Env::Prod));

        // Override "api-prod" to None (index 5) via sidebar 'e'.
        app.focus = Focus::Sidebar;
        app.sidebar_cursor = 2; // 0 is Overview, 1 is my-cluster, 2 is api-prod
        app.handle_key(KeyEvent::from(KeyCode::Char('e')));
        for _ in 0..5 {
            app.handle_key(KeyEvent::from(KeyCode::Down));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert_eq!(app.context_env("api-prod"), None);

        // Delete confirmation on "my-cluster" now requires typing the resource name (is_prod == true).
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["my-cluster".into()];
        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "web", "default", Health::Ok, vec![]));
        app.rows_by_ctx.insert("my-cluster".into(), map);
        app.handle_key(KeyEvent::from(KeyCode::Char('D')));
        assert!(matches!(
            app.modal,
            Modal::Confirm {
                kind: ConfirmKind::Delete { is_prod: true, .. },
                ..
            }
        ));
        app.modal = Modal::None;

        // Persisted overrides survive a fresh AppState load.
        let state2 = Arc::new(AppState::new(settings_path));
        let (tx2, _rx2) = tokio::sync::mpsc::unbounded_channel();
        let app2 = App::new(state2, tx2, None);
        assert_eq!(app2.context_env("my-cluster"), Some(Env::Prod));
        assert_eq!(app2.context_env("api-prod"), None);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn debug_prompt_launches_pod_and_node_debug_sessions() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["dev-ctx".into()];

        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "api-0", "app", Health::Ok, vec![]));
        app.rows_by_ctx.insert("dev-ctx".into(), map);

        // Pod: Shift+X opens DebugPrompt, select netshoot (index 1), Tab to target, select "api", Enter.
        app.handle_key(KeyEvent::from(KeyCode::Char('X')));
        assert!(matches!(
            app.modal,
            Modal::DebugPrompt {
                ref name,
                is_node: false,
                selected_preset: 0,
                ..
            } if name == "api-0"
        ));
        app.handle_event(AppEvent::ContainersLoaded {
            context: "dev-ctx".into(),
            namespace: "app".into(),
            pod: "api-0".into(),
            containers: vec!["api".into(), "sidecar".into()],
            running_containers: vec!["api".into(), "sidecar".into()],
        });
        app.handle_key(KeyEvent::from(KeyCode::Down));
        app.handle_key(KeyEvent::from(KeyCode::Tab));
        app.handle_key(KeyEvent::from(KeyCode::Down));
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(app.modal, Modal::None));
        assert!(matches!(
            app.pending_external,
            Some(PendingExternal::Debug {
                ref context,
                namespace: Some(ref ns),
                ref name,
                is_node: false,
                ref image,
                target: Some(ref tgt),
            }) if context == "dev-ctx" && ns == "app" && name == "api-0" && image == "nicolaka/netshoot:latest" && tgt == "api"
        ));

        // Node: Shift+X opens DebugPrompt with is_node = true, choose custom image.
        app.pending_external = None;
        app.active_kind = KindRef {
            group: String::new(),
            version: "v1".into(),
            kind: "Node".into(),
            plural: "nodes".into(),
            namespaced: false,
            verbs: vec![],
        };
        let mut node_map = HashMap::new();
        let mut node_row = sample_row("n1", "worker-1", "", Health::Ok, vec![]);
        node_row.namespace = None;
        node_map.insert("n1".into(), node_row);
        app.rows_by_ctx.insert("dev-ctx".into(), node_map);

        app.handle_key(KeyEvent::from(KeyCode::Char('X')));
        for _ in 0..DEBUG_IMAGES.len() {
            app.handle_key(KeyEvent::from(KeyCode::Down));
        }
        for ch in "debian:bookworm".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.pending_external,
            Some(PendingExternal::Debug {
                ref name,
                is_node: true,
                ref image,
                target: None,
                ..
            }) if name == "worker-1" && image == "debian:bookworm"
        ));
    }

    #[tokio::test]
    async fn view_state_resumes_when_cli_args_match_and_resets_when_different() {
        let dir = std::env::temp_dir().join("steerglass-tui-resume-test");
        let _ = std::fs::remove_dir_all(&dir);
        let settings_path = dir.join("settings.json");

        let contexts = vec![
            ContextInfo {
                name: "ctx-a".into(),
                cluster: "c1".into(),
                user: None,
                namespace: None,
                server: None,
                source: "kubeconfig".into(),
                is_current: true,
            },
            ContextInfo {
                name: "ctx-b".into(),
                cluster: "c2".into(),
                user: None,
                namespace: None,
                server: None,
                source: "kubeconfig".into(),
                is_current: false,
            },
        ];

        // First run: no CLI args, customize view settings and filters, then quit.
        {
            let state = Arc::new(AppState::new(settings_path.clone()));
            state.report.write().contexts = contexts.clone();
            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            let mut app = App::new_with_cli(state, tx, None, None);
            app.open_single_cluster("ctx-b".into());
            app.active_namespace = Some("payments".into());
            app.filter_text = "status:bad".into();
            app.resource_sort = ResourceSort::AgeNewestFirst;
            app.show_sidebar = false;
            app.active_kind = KindRef {
                group: "apps".into(),
                version: "v1".into(),
                kind: "Deployment".into(),
                plural: "deployments".into(),
                namespaced: true,
                verbs: vec![],
            };
            app.handle_key(KeyEvent::from(KeyCode::Char('q')));
            assert!(app.should_quit);
        }

        // Second run with matching CLI args (None, None): resumes saved state.
        {
            let state = Arc::new(AppState::new(settings_path.clone()));
            state.report.write().contexts = contexts.clone();
            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            let app = App::new_with_cli(state, tx, None, None);
            assert_eq!(app.screen, Screen::Resources);
            assert_eq!(app.selected_contexts, vec!["ctx-b".to_string()]);
            assert_eq!(app.active_namespace.as_deref(), Some("payments"));
            assert_eq!(app.filter_text, "status:bad");
            assert_eq!(app.resource_sort, ResourceSort::AgeNewestFirst);
            assert!(!app.show_sidebar);
            assert_eq!(app.active_kind.kind, "Deployment");
        }

        // Third run with different CLI args (-c ctx-a): does NOT restore old view/filters.
        {
            let state = Arc::new(AppState::new(settings_path.clone()));
            state.report.write().contexts = contexts.clone();
            let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
            let app = App::new_with_cli(state, tx, Some("ctx-a".into()), None);
            assert_eq!(app.screen, Screen::Resources);
            assert_eq!(app.selected_contexts, vec!["ctx-a".to_string()]);
            assert_eq!(app.active_namespace, None);
            assert_eq!(app.filter_text, "");
            assert_eq!(app.resource_sort, ResourceSort::NameAsc);
            assert!(app.show_sidebar);
            assert_eq!(app.active_kind.kind, "Pod");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn mouse_drag_resizes_panes_and_persists() {
        let dir = std::env::temp_dir().join("steerglass-tui-mouse-resize-test");
        let _ = std::fs::remove_dir_all(&dir);
        let settings_path = dir.join("settings.json");

        let state = Arc::new(AppState::new(settings_path.clone()));
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let mut app = App::new_with_cli(state, tx, None, None);
        app.screen = Screen::Overview;
        app.show_sidebar = true;
        app.term_size = (120, 45); // body_top = 3, body_bottom = 43, body_h = 40

        // Drag sidebar border from x=30 to x=41 -> sidebar_width = 42
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 30,
            row: 10,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.dragging, Some(DragTarget::Sidebar));
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Drag(MouseButton::Left),
            column: 41,
            row: 10,
            modifiers: KeyModifiers::NONE,
        });
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: 41,
            row: 10,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.dragging, None);
        assert_eq!(app.sidebar_width, 42);

        // Drag overview horizontal split from y = 3 + (40*48/100) = 22 to y = 31 (rel_y=28 -> 70%)
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 60,
            row: 22,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.dragging, Some(DragTarget::OverviewSplit));
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Drag(MouseButton::Left),
            column: 60,
            row: 31,
            modifiers: KeyModifiers::NONE,
        });
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: 60,
            row: 31,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.dragging, None);
        assert_eq!(app.overview_split_pct, 70);

        // Persisted pane sizes are restored on restart
        let state2 = Arc::new(AppState::new(settings_path));
        let (tx2, _rx2) = tokio::sync::mpsc::unbounded_channel();
        let app2 = App::new_with_cli(state2, tx2, None, None);
        assert_eq!(app2.sidebar_width, 42);
        assert_eq!(app2.overview_split_pct, 70);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn mouse_click_focuses_pane() {
        let mut app = test_app();
        app.screen = Screen::Overview;
        app.show_sidebar = true;
        app.focus = Focus::Main;
        app.overview_pane = OverviewPane::Clusters;
        app.term_size = (120, 45); // sidebar_width=30, body_top=3, split_y=22

        // Click inside sidebar
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 10,
            row: 10,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.focus, Focus::Sidebar);

        // Click inside bottom overview pane (Issues)
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 60,
            row: 35,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.focus, Focus::Main);
        assert_eq!(app.overview_pane, OverviewPane::Issues);

        // Click inside top overview pane (Clusters)
        app.handle_mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 60,
            row: 10,
            modifiers: KeyModifiers::NONE,
        });
        assert_eq!(app.focus, Focus::Main);
        assert_eq!(app.overview_pane, OverviewPane::Clusters);
    }

    #[tokio::test]
    async fn palette_matches_type_prefix_without_colon() {
        let mut app = test_app();
        app.contexts = vec![
            ContextInfo {
                name: "Internal".into(),
                cluster: "c1".into(),
                user: None,
                namespace: None,
                server: None,
                source: "kubeconfig".into(),
                is_current: true,
            },
            ContextInfo {
                name: "prod-internal".into(),
                cluster: "c2".into(),
                user: None,
                namespace: None,
                server: None,
                source: "kubeconfig".into(),
                is_current: false,
            },
        ];

        let labels: Vec<String> = app
            .palette_items("cluster int")
            .into_iter()
            .map(|i| i.label())
            .collect();
        assert_eq!(labels, vec!["Cluster: Internal", "Cluster: prod-internal"]);

        let res_labels: Vec<String> = app
            .palette_items("res dep")
            .into_iter()
            .map(|i| i.label())
            .collect();
        assert!(res_labels.iter().any(|l| l == "Resource: Deployment (apps)"));
        assert!(!res_labels.iter().any(|l| l.starts_with("Cluster:")));

        let single_labels: Vec<String> = app
            .palette_items("Internal")
            .into_iter()
            .map(|i| i.label())
            .collect();
        assert_eq!(
            single_labels,
            vec![
                "Cluster: Internal",
                "Context: Internal",
                "Cluster: prod-internal",
                "Context: prod-internal",
            ]
        );
    }

    #[tokio::test]
    async fn x_decodes_secret_data_in_yaml_viewer() {
        let yaml = [
            "apiVersion: v1",
            "kind: Secret",
            "metadata:",
            "  name: db-creds",
            "data:",
            "  username: YWRtaW4=",
            "  cert: 'bGluZTEKbGluZTI='",
            "  bin: /+8=",
        ]
        .join("\n");

        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["ctx".into()];
        app.active_kind = KindRef {
            group: String::new(),
            version: "v1".into(),
            kind: "Secret".into(),
            plural: "secrets".into(),
            namespaced: true,
            verbs: vec![],
        };
        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "db-creds", "default", Health::Ok, vec![]));
        app.rows_by_ctx.insert("ctx".into(), map);

        // Press 'x' on Secret row -> opens YamlViewer in decoded mode
        app.handle_key(KeyEvent::from(KeyCode::Char('x')));
        app.handle_event(AppEvent::YamlLoaded {
            context: "ctx".into(),
            name: "db-creds".into(),
            namespace: Some("default".into()),
            kind: app.active_kind.clone(),
            result: Ok((yaml.clone(), vec!["2026-12-02T12:00:00Z  Apply  kubectl".into()])),
        });

        match &app.modal {
            Modal::YamlViewer { lines, mode, .. } => {
                assert_eq!(*mode, YamlViewMode::Decoded);
                assert!(lines.contains(&"  username: admin".to_string()));
                assert!(lines.contains(&"  cert: |".to_string()));
                assert!(lines.contains(&"    line1".to_string()));
                assert!(lines.contains(&"    line2".to_string()));
                assert!(lines.contains(&"  bin: <binary: 2 bytes>".to_string()));
                // metadata is untouched
                assert!(lines.contains(&"  name: db-creds".to_string()));
            }
            _ => panic!("expected YamlViewer"),
        }

        // Press 'x' again inside YamlViewer -> toggles back to raw base64
        app.handle_key(KeyEvent::from(KeyCode::Char('x')));
        match &app.modal {
            Modal::YamlViewer { lines, mode, .. } => {
                assert_eq!(*mode, YamlViewMode::Raw);
                assert!(lines.contains(&"  username: YWRtaW4=".to_string()));
            }
            _ => panic!("expected YamlViewer"),
        }

        // Press 'i' inside YamlViewer -> switches to Interpreted mode
        app.handle_key(KeyEvent::from(KeyCode::Char('i')));
        match &app.modal {
            Modal::YamlViewer { mode, .. } => {
                assert_eq!(*mode, YamlViewMode::Interpreted);
            }
            _ => panic!("expected YamlViewer"),
        }

        // Press 'z' inside YamlViewer -> toggles fullscreen
        app.handle_key(KeyEvent::from(KeyCode::Char('z')));
        assert!(matches!(app.modal, Modal::YamlViewer { fullscreen: true, .. }));
        app.handle_key(KeyEvent::from(KeyCode::Char('z')));
        assert!(matches!(app.modal, Modal::YamlViewer { fullscreen: false, .. }));

        // Press 'c' inside YamlViewer -> copies displayed content and shows toast
        app.handle_key(KeyEvent::from(KeyCode::Char('c')));
        assert!(
            app.toast
                .as_ref()
                .is_some_and(|(msg, is_err, _)| !is_err && msg.contains("Copied"))
        );
    }

    #[tokio::test]
    async fn utilization_view_sorts_nodes_and_pods_by_cpu_and_memory() {
        let mut app = test_app();
        app.selected_contexts = vec!["ctx".into()];
        app.handle_key(KeyEvent::from(KeyCode::Char('u')));
        assert_eq!(app.screen, Screen::Utilization);

        app.handle_event(AppEvent::UtilizationLoaded {
            context: "ctx".into(),
            result: Ok(k8s::ClusterUtilization {
                metrics_available: true,
                nodes: vec![
                    k8s::NodeUsageEntry {
                        name: "node-a".into(),
                        cpu_used: Some(0.5),
                        cpu_req: 0.4,
                        cpu_alloc: 4.0,
                        mem_used: Some(4.0 * 1073741824.0),
                        mem_req: 2.0 * 1073741824.0,
                        mem_alloc: 8.0 * 1073741824.0,
                        pods: 3,
                    },
                    k8s::NodeUsageEntry {
                        name: "node-b".into(),
                        cpu_used: Some(2.0),
                        cpu_req: 1.5,
                        cpu_alloc: 4.0,
                        mem_used: Some(1.0 * 1073741824.0),
                        mem_req: 0.5 * 1073741824.0,
                        mem_alloc: 8.0 * 1073741824.0,
                        pods: 5,
                    },
                ],
                pods: vec![
                    k8s::PodUsageEntry {
                        namespace: "default".into(),
                        name: "mem-hog".into(),
                        node: Some("node-a".into()),
                        cpu_used: Some(0.1),
                        cpu_req: 0.1,
                        cpu_lim: None,
                        mem_used: Some(2.0 * 1073741824.0),
                        mem_req: 1.0 * 1073741824.0,
                        mem_lim: None,
                    },
                    k8s::PodUsageEntry {
                        namespace: "default".into(),
                        name: "cpu-hog".into(),
                        node: Some("node-b".into()),
                        cpu_used: Some(1.5),
                        cpu_req: 1.0,
                        cpu_lim: Some(2.0),
                        mem_used: Some(128.0 * 1048576.0),
                        mem_req: 128.0 * 1048576.0,
                        mem_lim: Some(256.0 * 1048576.0),
                    },
                ],
            }),
        });

        // Default sort: CPU desc -> node-b, cpu-hog first
        assert_eq!(app.utilization_nodes()[0].1.name, "node-b");
        assert_eq!(app.utilization_pods()[0].1.name, "cpu-hog");

        // Press 'm' -> Memory desc -> node-a, mem-hog first
        app.handle_key(KeyEvent::from(KeyCode::Char('m')));
        assert_eq!(app.utilization_nodes()[0].1.name, "node-a");
        assert_eq!(app.utilization_pods()[0].1.name, "mem-hog");

        // Filter with '/' -> filters both nodes and pods (e.g. by node name or pod name)
        app.handle_key(KeyEvent::from(KeyCode::Char('/')));
        for ch in "node-b".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert_eq!(app.utilization_nodes().len(), 1);
        assert_eq!(app.utilization_nodes()[0].1.name, "node-b");
        assert_eq!(app.utilization_pods().len(), 1);
        assert_eq!(app.utilization_pods()[0].1.name, "cpu-hog");
    }

    #[tokio::test]
    async fn shift_f_opens_port_forward_prompt_and_parses_ports() {
        assert_eq!(
            parse_port_forward_input("8080", None),
            Ok(PortForwardTarget {
                bind_addr: "127.0.0.1".into(),
                local_port: None,
                remote_port: 8080,
            })
        );
        assert_eq!(
            parse_port_forward_input("8080:80", None),
            Ok(PortForwardTarget {
                bind_addr: "127.0.0.1".into(),
                local_port: Some(8080),
                remote_port: 80,
            })
        );
        assert_eq!(
            parse_port_forward_input("0.0.0.0:9090:80", None),
            Ok(PortForwardTarget {
                bind_addr: "0.0.0.0".into(),
                local_port: Some(9090),
                remote_port: 80,
            })
        );
        assert_eq!(
            parse_port_forward_input("[::1]:9090:80", None),
            Ok(PortForwardTarget {
                bind_addr: "::1".into(),
                local_port: Some(9090),
                remote_port: 80,
            })
        );
        assert_eq!(
            parse_port_forward_input("0.0.0.0", Some(8080)),
            Ok(PortForwardTarget {
                bind_addr: "0.0.0.0".into(),
                local_port: None,
                remote_port: 8080,
            })
        );
        assert!(parse_port_forward_input("", None).is_err());
        assert!(parse_port_forward_input("0", None).is_err());

        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["ctx".into()];
        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "web-0", "default", Health::Ok, vec![]));
        app.rows_by_ctx.insert("ctx".into(), map);

        app.handle_key(KeyEvent::from(KeyCode::Char('F')));
        assert!(matches!(
            app.modal,
            Modal::PortForwardPrompt {
                ref kind,
                ref name,
                ..
            } if kind == "Pod" && name == "web-0"
        ));
    }

    #[tokio::test]
    async fn logs_viewer_w_toggles_wrap_and_sanitizes_control_chars() {
        let mut app = test_app();
        app.modal = Modal::LogsViewer {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "web-0".into(),
            container: None,
            containers: vec![],
            lines: vec![],
            fullscreen: false,
            scroll: 0,
            follow: true,
            timestamps: false,
            wrap: false,
            filter_active: false,
            filter_text: String::new(),
            search_active: false,
            search_text: String::new(),
            search_match: None,
            container_picker: None,
            generation: 1,
            error: None,
        };

        app.handle_event(AppEvent::LogLine {
            generation: 1,
            line: "\x1b[32mINFO\x1b[0m\thello\r\x1b]0;title\x07world".into(),
        });
        if let Modal::LogsViewer { ref lines, wrap, .. } = app.modal {
            assert!(!wrap);
            assert_eq!(lines, &["INFO    helloworld"]);
        } else {
            panic!("expected LogsViewer");
        }

        app.handle_key(KeyEvent::from(KeyCode::Char('w')));
        assert!(matches!(app.modal, Modal::LogsViewer { wrap: true, .. }));
        app.handle_key(KeyEvent::from(KeyCode::Char('w')));
        assert!(matches!(app.modal, Modal::LogsViewer { wrap: false, .. }));

        // Filtering with '/'
        app.handle_event(AppEvent::LogLine {
            generation: 1,
            line: "WARN something else".into(),
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('/')));
        assert!(matches!(app.modal, Modal::LogsViewer { filter_active: true, .. }));
        app.handle_key(KeyEvent::from(KeyCode::Char('w')));
        app.handle_key(KeyEvent::from(KeyCode::Char('a')));
        app.handle_key(KeyEvent::from(KeyCode::Char('r')));
        app.handle_key(KeyEvent::from(KeyCode::Char('n')));
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        if let Modal::LogsViewer {
            filter_active,
            ref filter_text,
            wrap,
            ..
        } = app.modal
        {
            assert!(!filter_active);
            assert_eq!(filter_text, "warn");
            // Typing 'w' while filter_active must not toggle wrap.
            assert!(!wrap);
        } else {
            panic!("expected LogsViewer");
        }
        // First Esc clears filter_text; second Esc closes LogsViewer.
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::LogsViewer { ref filter_text, .. } if filter_text.is_empty()));

        // Searching with 's', 'n', 'N'
        app.handle_event(AppEvent::LogLine {
            generation: 1,
            line: "ERROR second match".into(),
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('s')));
        assert!(matches!(app.modal, Modal::LogsViewer { search_active: true, .. }));
        for ch in "match".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::LogsViewer {
                search_active: false,
                search_match: Some(2),
                follow: false,
                ..
            }
        ));
        app.handle_key(KeyEvent::from(KeyCode::Char('n')));
        assert!(matches!(app.modal, Modal::LogsViewer { search_match: Some(2), .. }));
        app.handle_key(KeyEvent::from(KeyCode::Char('N')));
        assert!(matches!(app.modal, Modal::LogsViewer { search_match: Some(2), .. }));

        // First Esc clears search_text; second Esc closes LogsViewer.
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::LogsViewer { ref search_text, .. } if search_text.is_empty()));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::None));
    }

    #[tokio::test]
    async fn logs_viewer_multi_container_restarts_and_selects() {
        let mut app = test_app();
        app.log_gen = 1;
        app.modal = Modal::LogsViewer {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "ingress-pod".into(),
            container: None,
            containers: vec![],
            lines: vec![],
            fullscreen: false,
            scroll: 0,
            follow: true,
            timestamps: false,
            wrap: false,
            filter_active: false,
            filter_text: String::new(),
            search_active: false,
            search_text: String::new(),
            search_match: None,
            container_picker: None,
            generation: 1,
            error: Some("a container name must be specified".into()),
        };

        // ContainersLoaded picks first container, clears BadRequest error, and restarts stream.
        app.handle_event(AppEvent::ContainersLoaded {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "ingress-pod".into(),
            containers: vec!["haproxy-ingress".into(), "access-logs".into()],
            running_containers: vec!["haproxy-ingress".into(), "access-logs".into()],
        });
        assert!(matches!(
            app.modal,
            Modal::LogsViewer {
                container: Some(ref c),
                error: None,
                generation: 2,
                ..
            } if c == "haproxy-ingress"
        ));

        // Pressing 'c' opens container picker; 'j' + Enter switches to 'access-logs'.
        app.handle_key(KeyEvent::from(KeyCode::Char('c')));
        assert!(matches!(app.modal, Modal::LogsViewer { container_picker: Some(0), .. }));
        app.handle_key(KeyEvent::from(KeyCode::Char('j')));
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::LogsViewer {
                container: Some(ref c),
                container_picker: None,
                generation: 3,
                ..
            } if c == "access-logs"
        ));
    }

    #[tokio::test]
    async fn container_picker_before_entering_logs_and_shell() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["ctx".into()];
        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "ingress-pod", "default", Health::Ok, vec![]));
        app.rows_by_ctx.insert("ctx".into(), map);

        // Pressing 'l' opens ContainerPicker first; multi-container stays in picker until user chooses.
        app.handle_key(KeyEvent::from(KeyCode::Char('l')));
        assert!(matches!(
            app.modal,
            Modal::ContainerPicker {
                purpose: ContainerPurpose::Logs,
                loading: true,
                ..
            }
        ));
        app.handle_event(AppEvent::ContainersLoaded {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "ingress-pod".into(),
            containers: vec!["haproxy-ingress".into(), "access-logs".into()],
            running_containers: vec!["haproxy-ingress".into(), "access-logs".into()],
        });
        assert!(matches!(
            app.modal,
            Modal::ContainerPicker {
                purpose: ContainerPurpose::Logs,
                loading: false,
                ..
            }
        ));
        // Choosing '2' enters LogsViewer on 'access-logs', and 'c' can switch afterwards.
        app.handle_key(KeyEvent::from(KeyCode::Char('2')));
        assert!(matches!(
            app.modal,
            Modal::LogsViewer {
                container: Some(ref c),
                ref containers,
                ..
            } if c == "access-logs" && containers.len() == 2
        ));
        app.handle_key(KeyEvent::from(KeyCode::Char('c')));
        assert!(matches!(app.modal, Modal::LogsViewer { container_picker: Some(1), .. }));

        // Pressing 's' on a multi-container pod opens ContainerPicker before launching Shell.
        app.modal = Modal::None;
        app.handle_key(KeyEvent::from(KeyCode::Char('s')));
        assert!(matches!(
            app.modal,
            Modal::ContainerPicker {
                purpose: ContainerPurpose::Shell,
                loading: true,
                ..
            }
        ));
        app.handle_event(AppEvent::ContainersLoaded {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "ingress-pod".into(),
            containers: vec!["haproxy-ingress".into(), "access-logs".into()],
            running_containers: vec!["haproxy-ingress".into(), "access-logs".into()],
        });
        assert!(app.pending_external.is_none());
        app.handle_key(KeyEvent::from(KeyCode::Char('j')));
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.pending_external,
            Some(PendingExternal::Shell {
                container: Some(ref c),
                ..
            }) if c == "access-logs"
        ));

        // Single-container pod skips the picker and launches Shell directly.
        app.pending_external = None;
        app.handle_key(KeyEvent::from(KeyCode::Char('s')));
        app.handle_event(AppEvent::ContainersLoaded {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "ingress-pod".into(),
            containers: vec!["only-one".into()],
            running_containers: vec!["only-one".into()],
        });
        assert!(matches!(app.modal, Modal::None));
        assert!(matches!(
            app.pending_external,
            Some(PendingExternal::Shell {
                container: Some(ref c),
                ..
            }) if c == "only-one"
        ));

        // Pod with multiple containers (e.g. terminated init + 1 running) skips the picker for Logs and Shell.
        app.modal = Modal::None;
        app.handle_key(KeyEvent::from(KeyCode::Char('l')));
        app.handle_event(AppEvent::ContainersLoaded {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "ingress-pod".into(),
            containers: vec!["init-cfg".into(), "app".into()],
            running_containers: vec!["app".into()],
        });
        assert!(matches!(
            app.modal,
            Modal::LogsViewer {
                container: Some(ref c),
                ..
            } if c == "app"
        ));

        app.modal = Modal::None;
        app.pending_external = None;
        app.handle_key(KeyEvent::from(KeyCode::Char('s')));
        app.handle_event(AppEvent::ContainersLoaded {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "ingress-pod".into(),
            containers: vec!["init-cfg".into(), "app".into()],
            running_containers: vec!["app".into()],
        });
        assert!(matches!(app.modal, Modal::None));
        assert!(matches!(
            app.pending_external,
            Some(PendingExternal::Shell {
                container: Some(ref c),
                ..
            }) if c == "app"
        ));
    }

    #[tokio::test]
    async fn describe_viewer_opens_via_v_and_palette() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["ctx".into()];
        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "web-0", "default", Health::Ok, vec![]));
        app.rows_by_ctx.insert("ctx".into(), map);

        app.handle_key(KeyEvent::from(KeyCode::Char('d')));
        assert!(matches!(
            app.modal,
            Modal::DescribeViewer {
                ref name,
                loading: true,
                ..
            } if name == "web-0"
        ));

        app.handle_event(AppEvent::DescribeLoaded {
            context: "ctx".into(),
            name: "web-0".into(),
            namespace: Some("default".into()),
            kind: app.active_kind.clone(),
            result: Ok("Name: web-0\nNamespace: default\n".into()),
        });
        assert!(matches!(
            app.modal,
            Modal::DescribeViewer {
                loading: false,
                ref lines,
                ..
            } if lines == &["Name: web-0", "Namespace: default"]
        ));

        app.handle_key(KeyEvent::from(KeyCode::Char('z')));
        assert!(matches!(app.modal, Modal::DescribeViewer { fullscreen: true, .. }));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::None));

        // Command palette ':describe' also opens DescribeViewer.
        assert!(app
            .palette_items("describe")
            .iter()
            .any(|p| matches!(p, PaletteItem::Describe)));
    }

    #[tokio::test]
    async fn events_viewer_opens_via_e_and_palette() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["ctx".into()];
        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "web-0", "default", Health::Ok, vec![]));
        app.rows_by_ctx.insert("ctx".into(), map);

        app.handle_key(KeyEvent::from(KeyCode::Char('e')));
        assert!(matches!(
            app.modal,
            Modal::EventsViewer {
                target: EventsTarget::Resource { ref name, .. },
                loading: true,
                ..
            } if name == "web-0"
        ));
        app.handle_event(AppEvent::ResourceEventsLoaded {
            context: "ctx".into(),
            kind: app.active_kind.clone(),
            namespace: Some("default".into()),
            name: "web-0".into(),
            result: Ok(vec![
                "  1m  Warning  BackOff  [kubelet]  restarting".into(),
                "  2m  Normal   Pulled   [kubelet]  pulled image".into(),
            ]),
        });
        assert!(matches!(
            app.modal,
            Modal::EventsViewer {
                loading: false,
                ref lines,
                ..
            } if lines.len() == 2 && lines[0].contains("BackOff")
        ));

        // Filter with '/' and toggle wrap 'w' and fullscreen 'z'
        app.handle_key(KeyEvent::from(KeyCode::Char('/')));
        for ch in "Warning".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        app.handle_key(KeyEvent::from(KeyCode::Char('w')));
        app.handle_key(KeyEvent::from(KeyCode::Char('z')));
        assert!(matches!(
            app.modal,
            Modal::EventsViewer {
                ref filter_text,
                wrap: false,
                fullscreen: true,
                ..
            } if filter_text == "Warning"
        ));
        // First Esc clears filter; second Esc closes EventsViewer
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::None));

        // ':events' opens ClusterEvents view directly
        app.handle_key(KeyEvent::from(KeyCode::Char(':')));
        for ch in "events".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::EventsViewer {
                target: EventsTarget::Cluster { .. },
                ..
            }
        ));
    }

    #[tokio::test]
    async fn trigger_cronjob_opens_confirm_via_t_and_palette() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["ctx".into()];
        app.active_kind = KindRef {
            group: "batch".into(),
            version: "v1".into(),
            kind: "CronJob".into(),
            plural: "cronjobs".into(),
            namespaced: true,
            verbs: Vec::new(),
        };
        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "nightly", "ops", Health::Ok, vec![]));
        app.rows_by_ctx.insert("ctx".into(), map);

        app.handle_key(KeyEvent::from(KeyCode::Char('t')));
        assert!(matches!(
            app.modal,
            Modal::Confirm {
                kind: ConfirmKind::TriggerCronJob { ref name, ref namespace, .. },
                ..
            } if name == "nightly" && namespace == "ops"
        ));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::None));

        app.handle_key(KeyEvent::from(KeyCode::Char(':')));
        for ch in "trigger".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::Confirm {
                kind: ConfirmKind::TriggerCronJob { ref name, .. },
                ..
            } if name == "nightly"
        ));
    }

    #[tokio::test]
    async fn rollout_restart_opens_confirm_via_r_and_palette_for_supported_kinds() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["ctx".into()];
        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "web", "prod", Health::Ok, vec![]));
        app.rows_by_ctx.insert("ctx".into(), map);

        for (group, kind, plural) in [
            ("apps", "Deployment", "deployments"),
            ("apps", "StatefulSet", "statefulsets"),
            ("apps", "DaemonSet", "daemonsets"),
            ("argoproj.io", "Rollout", "rollouts"),
            ("apps.openshift.io", "DeploymentConfig", "deploymentconfigs"),
            ("apps.kruise.io", "CloneSet", "clonesets"),
            ("serving.knative.dev", "Service", "services"),
        ] {
            app.active_kind = KindRef {
                group: group.into(),
                version: "v1".into(),
                kind: kind.into(),
                plural: plural.into(),
                namespaced: true,
                verbs: Vec::new(),
            };
            app.modal = Modal::None;
            app.handle_key(KeyEvent::from(KeyCode::Char('r')));
            assert!(
                matches!(
                    app.modal,
                    Modal::Confirm {
                        kind: ConfirmKind::Restart { ref name, kind: ref k, .. },
                        ..
                    } if name == "web" && k.kind == kind && k.group == group
                ),
                "pressing r should open restart confirm for {group}/{kind}"
            );
        }

        // Command palette also triggers rollout restart for supported kinds.
        app.modal = Modal::None;
        app.handle_key(KeyEvent::from(KeyCode::Char(':')));
        for ch in "rollout".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::Confirm {
                kind: ConfirmKind::Restart { ref name, .. },
                ..
            } if name == "web"
        ));

        // Unsupported kinds (e.g. core Service, Job, ReplicaSet) do not open restart confirm on r.
        for (group, kind, plural) in [
            ("", "Service", "services"),
            ("apps", "ReplicaSet", "replicasets"),
            ("batch", "Job", "jobs"),
        ] {
            app.active_kind = KindRef {
                group: group.into(),
                version: "v1".into(),
                kind: kind.into(),
                plural: plural.into(),
                namespaced: true,
                verbs: Vec::new(),
            };
            app.modal = Modal::None;
            app.handle_key(KeyEvent::from(KeyCode::Char('r')));
            assert!(
                matches!(app.modal, Modal::None),
                "pressing r should not open restart confirm for {group}/{kind}"
            );
        }
    }

    #[tokio::test]
    async fn help_modal_filters_and_clears() {
        let mut app = test_app();
        app.handle_key(KeyEvent::from(KeyCode::Char('?')));
        assert!(matches!(app.modal, Modal::Help { filter_active: false, .. }));

        app.handle_key(KeyEvent::from(KeyCode::Char('/')));
        for ch in "cronjob".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::Help {
                filter_active: false,
                ref filter_text,
                ..
            } if filter_text == "cronjob"
        ));

        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(
            app.modal,
            Modal::Help {
                ref filter_text,
                ..
            } if filter_text.is_empty()
        ));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::None));
    }

    #[tokio::test]
    async fn containers_view_opens_and_launches_logs_and_shell() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["ctx".into()];
        let mut map = HashMap::new();
        map.insert("1".into(), sample_row("1", "ingress-pod", "default", Health::Ok, vec![]));
        app.rows_by_ctx.insert("ctx".into(), map);

        app.handle_key(KeyEvent::from(KeyCode::Char('c')));
        assert_eq!(app.screen, Screen::Containers);
        assert!(matches!(
            app.containers_view,
            Some(ref cv) if cv.pod == "ingress-pod" && cv.loading
        ));

        app.handle_event(AppEvent::PodContainersLoaded {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "ingress-pod".into(),
            result: Ok(vec![
                k8s::PodContainerInfo {
                    name: "haproxy-ingress".into(),
                    kind: "container".into(),
                    image: "haproxy:latest".into(),
                    state: "Running".into(),
                    ready: true,
                    restarts: 0,
                    ports: "80/TCP".into(),
                },
                k8s::PodContainerInfo {
                    name: "access-logs".into(),
                    kind: "container".into(),
                    image: "busybox".into(),
                    state: "Running".into(),
                    ready: true,
                    restarts: 0,
                    ports: "".into(),
                },
            ]),
        });

        app.handle_key(KeyEvent::from(KeyCode::Char('j')));
        app.handle_key(KeyEvent::from(KeyCode::Char('d')));
        assert!(matches!(
            app.modal,
            Modal::DebugPrompt {
                selected_target: 2,
                ..
            }
        ));

        app.modal = Modal::None;
        app.handle_key(KeyEvent::from(KeyCode::Char('c')));
        app.handle_event(AppEvent::PodContainersLoaded {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "ingress-pod".into(),
            result: Ok(vec![
                k8s::PodContainerInfo {
                    name: "haproxy-ingress".into(),
                    kind: "container".into(),
                    image: "haproxy:latest".into(),
                    state: "Running".into(),
                    ready: true,
                    restarts: 0,
                    ports: "80/TCP".into(),
                },
                k8s::PodContainerInfo {
                    name: "access-logs".into(),
                    kind: "container".into(),
                    image: "busybox".into(),
                    state: "Running".into(),
                    ready: true,
                    restarts: 0,
                    ports: "".into(),
                },
            ]),
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('j')));
        app.handle_key(KeyEvent::from(KeyCode::Char('s')));
        assert!(matches!(app.modal, Modal::None));
        assert!(matches!(
            app.pending_external,
            Some(PendingExternal::Shell {
                container: Some(ref c),
                ..
            }) if c == "access-logs"
        ));
    }

    #[tokio::test]
    async fn palette_context_switches_cluster_and_default_namespace() {
        let mut app = test_app();
        app.contexts = vec![
            crate::core::kubeconfig::ContextInfo {
                name: "prod-ctx".into(),
                cluster: "prod-cluster".into(),
                user: None,
                namespace: Some("payments".into()),
                server: None,
                source: "test".into(),
                is_current: false,
            },
            crate::core::kubeconfig::ContextInfo {
                name: "dev-ctx".into(),
                cluster: "dev-cluster".into(),
                user: None,
                namespace: None,
                server: None,
                source: "test".into(),
                is_current: true,
            },
        ];

        let items = app.palette_items("context prod");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].label(), "Context: prod-ctx (ns: payments)");

        app.modal = Modal::CommandPalette {
            query: "context prod".into(),
            selected: 0,
        };
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert_eq!(app.selected_contexts, vec!["prod-ctx".to_string()]);
        assert_eq!(app.active_namespace.as_deref(), Some("payments"));
        assert_eq!(app.screen, Screen::Resources);

        // Switching to a context without a default namespace clears active_namespace
        app.modal = Modal::CommandPalette {
            query: "context dev".into(),
            selected: 0,
        };
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert_eq!(app.selected_contexts, vec!["dev-ctx".to_string()]);
        assert_eq!(app.active_namespace, None);
    }

    #[tokio::test]
    async fn workload_navigation_to_controlled_pods_and_esc_clears() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.selected_contexts = vec!["ctx".into()];
        app.active_kind = KindRef {
            group: "apps".into(),
            version: "v1".into(),
            kind: "Deployment".into(),
            plural: "deployments".into(),
            namespaced: true,
            verbs: vec![],
        };
        let mut map = HashMap::new();
        map.insert(
            "dep-1".into(),
            Row {
                uid: "dep-1".into(),
                name: "web".into(),
                namespace: Some("prod".into()),
                created: None,
                last_restart: None,
                cells: vec!["2/2".into()],
                health: Health::Ok,
            },
        );
        app.rows_by_ctx.insert("ctx".into(), map);

        app.active_namespace = Some("all-ns".into());
        app.filter_text = "web".into();
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert_eq!(
            app.pending_pod_nav,
            Some(("ctx".into(), "prod".into(), "Deployment".into(), "web".into()))
        );

        app.handle_event(AppEvent::WorkloadPodsLoaded {
            context: "ctx".into(),
            namespace: "prod".into(),
            kind: "Deployment".into(),
            name: "web".into(),
            result: Ok(k8s::WorkloadPodsData {
                selector: "app=web".into(),
                pods: vec![],
            }),
        });

        assert_eq!(app.active_kind.kind, "Pod");
        assert_eq!(app.active_namespace.as_deref(), Some("prod"));
        assert_eq!(app.filter_text, "");
        assert_eq!(
            app.active_label_selector,
            Some(("Deployment/web".into(), "app=web".into()))
        );

        // Esc returns back to the Deployment view with its previous namespace and filter
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert_eq!(app.active_kind.kind, "Deployment");
        assert_eq!(app.active_namespace.as_deref(), Some("all-ns"));
        assert_eq!(app.filter_text, "web");
        assert_eq!(app.active_label_selector, None);
    }

    #[tokio::test]
    async fn workload_ops_prompt_pod_and_container_selection() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.selected_contexts = vec!["ctx".into()];
        app.active_kind = KindRef {
            group: "apps".into(),
            version: "v1".into(),
            kind: "StatefulSet".into(),
            plural: "statefulsets".into(),
            namespaced: true,
            verbs: vec![],
        };
        let mut map = HashMap::new();
        map.insert(
            "sts-1".into(),
            Row {
                uid: "sts-1".into(),
                name: "db".into(),
                namespace: Some("data".into()),
                created: None,
                last_restart: None,
                cells: vec!["2/2".into()],
                health: Health::Ok,
            },
        );
        app.rows_by_ctx.insert("ctx".into(), map);

        let sample_pods = || {
            Ok(k8s::WorkloadPodsData {
                selector: "app=db".into(),
                pods: vec![
                    k8s::ControlledPodInfo {
                        name: "db-0".into(),
                        phase: "Running".into(),
                        ready: "2/2".into(),
                        restarts: 0,
                        node: "node-a".into(),
                    },
                    k8s::ControlledPodInfo {
                        name: "db-1".into(),
                        phase: "Running".into(),
                        ready: "2/2".into(),
                        restarts: 1,
                        node: "node-b".into(),
                    },
                ],
            })
        };

        // 1. Logs ('l') -> PodPicker -> select db-1 -> ContainerPicker -> select sidecar -> LogsViewer
        app.handle_key(KeyEvent::from(KeyCode::Char('l')));
        assert!(matches!(
            app.modal,
            Modal::PodPicker {
                purpose: PodPurpose::Logs,
                loading: true,
                ..
            }
        ));
        app.handle_event(AppEvent::WorkloadPodsLoaded {
            context: "ctx".into(),
            namespace: "data".into(),
            kind: "StatefulSet".into(),
            name: "db".into(),
            result: sample_pods(),
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('2')));
        assert!(matches!(
            app.modal,
            Modal::ContainerPicker {
                ref pod,
                purpose: ContainerPurpose::Logs,
                loading: true,
                ..
            } if pod == "db-1"
        ));
        app.handle_event(AppEvent::ContainersLoaded {
            context: "ctx".into(),
            namespace: "data".into(),
            pod: "db-1".into(),
            containers: vec!["postgres".into(), "metrics".into()],
            running_containers: vec!["postgres".into(), "metrics".into()],
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('2')));
        assert!(matches!(
            app.modal,
            Modal::LogsViewer {
                ref pod,
                container: Some(ref c),
                ..
            } if pod == "db-1" && c == "metrics"
        ));

        // 2. Shell ('s') -> PodPicker -> select db-0 -> ContainerPicker -> PendingExternal::Shell
        app.modal = Modal::None;
        app.handle_key(KeyEvent::from(KeyCode::Char('s')));
        app.handle_event(AppEvent::WorkloadPodsLoaded {
            context: "ctx".into(),
            namespace: "data".into(),
            kind: "StatefulSet".into(),
            name: "db".into(),
            result: sample_pods(),
        });
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::ContainerPicker {
                ref pod,
                purpose: ContainerPurpose::Shell,
                ..
            } if pod == "db-0"
        ));
        app.handle_event(AppEvent::ContainersLoaded {
            context: "ctx".into(),
            namespace: "data".into(),
            pod: "db-0".into(),
            containers: vec!["postgres".into()],
            running_containers: vec!["postgres".into()],
        });
        assert!(matches!(
            app.pending_external,
            Some(PendingExternal::Shell {
                ref pod,
                container: Some(ref c),
                ..
            }) if pod == "db-0" && c == "postgres"
        ));

        // 3. Port-Forward ('F') -> PodPicker -> select db-1 -> PortForwardPrompt for Pod db-1
        app.modal = Modal::None;
        app.handle_key(KeyEvent::from(KeyCode::Char('F')));
        app.handle_event(AppEvent::WorkloadPodsLoaded {
            context: "ctx".into(),
            namespace: "data".into(),
            kind: "StatefulSet".into(),
            name: "db".into(),
            result: sample_pods(),
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('j')));
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::PortForwardPrompt {
                ref kind,
                ref name,
                ..
            } if kind == "Pod" && name == "db-1"
        ));

        // 4. Containers ('c') -> PodPicker -> select db-0 -> Screen::Containers for db-0 -> Esc exits back
        app.modal = Modal::None;
        app.handle_key(KeyEvent::from(KeyCode::Char('c')));
        app.handle_event(AppEvent::WorkloadPodsLoaded {
            context: "ctx".into(),
            namespace: "data".into(),
            kind: "StatefulSet".into(),
            name: "db".into(),
            result: sample_pods(),
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('1')));
        assert_eq!(app.screen, Screen::Containers);
        assert!(matches!(
            app.containers_view,
            Some(ref cv) if cv.pod == "db-0"
        ));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert_eq!(app.screen, Screen::Resources);
        assert!(app.containers_view.is_none());

        // Pressing 'y' on StatefulSet still opens YamlViewer
        app.modal = Modal::None;
        app.handle_key(KeyEvent::from(KeyCode::Char('y')));
        assert!(matches!(app.modal, Modal::YamlViewer { .. }));

        // 5. Debug ('X') -> PodPicker -> select db-0 -> DebugPrompt for db-0
        app.modal = Modal::None;
        app.handle_key(KeyEvent::from(KeyCode::Char('X')));
        app.handle_event(AppEvent::WorkloadPodsLoaded {
            context: "ctx".into(),
            namespace: "data".into(),
            kind: "StatefulSet".into(),
            name: "db".into(),
            result: sample_pods(),
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('1')));
        assert!(matches!(
            app.modal,
            Modal::DebugPrompt {
                ref name,
                is_node: false,
                ..
            } if name == "db-0"
        ));
    }

    #[tokio::test]
    async fn yaml_viewer_search_jumps_next_prev_and_esc_clears() {
        let mut app = test_app();
        app.modal = Modal::YamlViewer {
            context: "ctx".into(),
            kind: KindRef {
                group: "".into(),
                version: "v1".into(),
                kind: "Pod".into(),
                plural: "pods".into(),
                namespaced: true,
                verbs: vec![],
            },
            namespace: Some("default".into()),
            name: "web".into(),
            raw_lines: vec![
                "apiVersion: v1".into(),
                "kind: Pod".into(),
                "spec:".into(),
                "  containers:".into(),
                "    - name: nginx".into(),
                "      image: nginx:1.25".into(),
            ],
            managed_fields_lines: vec![
                "2026-12-02T12:00:00Z  Apply  kubectl".into(),
                "  spec.containers".into(),
            ],
            lines: vec![
                "apiVersion: v1".into(),
                "kind: Pod".into(),
                "spec:".into(),
                "  containers:".into(),
                "    - name: nginx".into(),
                "      image: nginx:1.25".into(),
            ],
            mode: YamlViewMode::Raw,
            fullscreen: false,
            scroll: 0,
            search_active: false,
            search_text: String::new(),
            search_match: None,
            loading: false,
            error: None,
        };

        // '/' activates search and typing jumps to first match (line 4: "- name: nginx")
        app.handle_key(KeyEvent::from(KeyCode::Char('/')));
        for ch in "nginx".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::YamlViewer {
                search_active: false,
                search_match: Some(4),
                scroll: 4,
                ..
            }
        ));

        // 'n' jumps to next match (line 5)
        app.handle_key(KeyEvent::from(KeyCode::Char('n')));
        assert!(matches!(
            app.modal,
            Modal::YamlViewer {
                search_match: Some(5),
                scroll: 5,
                ..
            }
        ));

        // 'N' jumps back to previous match (line 4)
        app.handle_key(KeyEvent::from(KeyCode::Char('N')));
        assert!(matches!(
            app.modal,
            Modal::YamlViewer {
                search_match: Some(4),
                scroll: 4,
                ..
            }
        ));

        // First Esc clears search; second Esc closes YamlViewer
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(
            app.modal,
            Modal::YamlViewer {
                ref search_text,
                search_match: None,
                ..
            } if search_text.is_empty()
        ));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::None));
    }

    #[tokio::test]
    async fn describe_viewer_search_jumps_next_prev_and_esc_clears() {
        let mut app = test_app();
        app.modal = Modal::DescribeViewer {
            context: "ctx".into(),
            kind: KindRef {
                group: "".into(),
                version: "v1".into(),
                kind: "Pod".into(),
                plural: "pods".into(),
                namespaced: true,
                verbs: Vec::new(),
            },
            namespace: Some("default".into()),
            name: "web-0".into(),
            lines: vec![
                "Name:         web-0".into(),
                "Namespace:    default".into(),
                "Containers:".into(),
                "  app:".into(),
                "    Image:    nginx:1.25".into(),
                "    Port:     80/TCP".into(),
                "  sidecar:".into(),
                "    Image:    envoy:latest".into(),
            ],
            fullscreen: false,
            wrap: true,
            scroll: 0,
            search_active: false,
            search_text: String::new(),
            search_match: None,
            loading: false,
            error: None,
        };

        app.handle_key(KeyEvent::from(KeyCode::Char('/')));
        for ch in "image".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(
            app.modal,
            Modal::DescribeViewer {
                search_active: false,
                search_match: Some(4),
                scroll: 4,
                ..
            }
        ));

        app.handle_key(KeyEvent::from(KeyCode::Char('n')));
        assert!(matches!(
            app.modal,
            Modal::DescribeViewer {
                search_match: Some(7),
                scroll: 7,
                ..
            }
        ));

        app.handle_key(KeyEvent::from(KeyCode::Char('N')));
        assert!(matches!(
            app.modal,
            Modal::DescribeViewer {
                search_match: Some(4),
                scroll: 4,
                ..
            }
        ));

        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(
            app.modal,
            Modal::DescribeViewer {
                ref search_text,
                search_match: None,
                ..
            } if search_text.is_empty()
        ));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::None));
    }

    #[tokio::test]
    async fn yaml_viewer_m_toggles_managed_fields_timeline() {
        let mut app = test_app();
        app.modal = Modal::YamlViewer {
            context: "ctx".into(),
            kind: KindRef {
                group: "".into(),
                version: "v1".into(),
                kind: "Pod".into(),
                plural: "pods".into(),
                namespaced: true,
                verbs: vec![],
            },
            namespace: Some("default".into()),
            name: "web".into(),
            raw_lines: vec!["kind: Pod".into()],
            managed_fields_lines: vec![
                "2026-12-02T12:00:00Z  Apply  argocd".into(),
                "  spec.containers".into(),
            ],
            lines: vec!["kind: Pod".into()],
            mode: YamlViewMode::Raw,
            fullscreen: false,
            scroll: 0,
            search_active: false,
            search_text: String::new(),
            search_match: None,
            loading: false,
            error: None,
        };

        app.handle_key(KeyEvent::from(KeyCode::Char('m')));
        assert!(matches!(
            app.modal,
            Modal::YamlViewer {
                mode: YamlViewMode::ManagedFields,
                ref lines,
                ..
            } if lines.iter().any(|l| l.contains("argocd"))
        ));

        app.handle_key(KeyEvent::from(KeyCode::Char('m')));
        assert!(matches!(
            app.modal,
            Modal::YamlViewer {
                mode: YamlViewMode::Raw,
                ref lines,
                ..
            } if lines == &vec!["kind: Pod".to_string()]
        ));
    }

    #[tokio::test]
    async fn revision_history_opens_diffs_and_toggles_full_yaml() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.selected_contexts = vec!["ctx".into()];
        app.active_kind = KindRef {
            group: "apps".into(),
            version: "v1".into(),
            kind: "Deployment".into(),
            plural: "deployments".into(),
            namespaced: true,
            verbs: vec![],
        };
        let mut map = HashMap::new();
        map.insert(
            "dep-1".into(),
            Row {
                uid: "dep-1".into(),
                name: "web".into(),
                namespace: Some("prod".into()),
                created: None,
                last_restart: None,
                cells: vec!["2/2".into()],
                health: Health::Ok,
            },
        );
        app.rows_by_ctx.insert("ctx".into(), map);

        app.handle_key(KeyEvent::from(KeyCode::Char('H')));
        assert!(matches!(
            app.modal,
            Modal::RevisionHistory {
                loading: true,
                ref name,
                ..
            } if name == "web"
        ));

        app.handle_event(AppEvent::RevisionsLoaded {
            context: "ctx".into(),
            namespace: "prod".into(),
            kind: "Deployment".into(),
            name: "web".into(),
            result: Ok(vec![
                k8s::WorkloadRevision {
                    revision: 2,
                    name: "web-v2".into(),
                    created: "2026-12-02T12:00:00Z".into(),
                    change_cause: Some("bump to 1.26".into()),
                    images: "nginx:1.26".into(),
                    yaml: "image: nginx:1.26\nreplicas: 2\n".into(),
                },
                k8s::WorkloadRevision {
                    revision: 1,
                    name: "web-v1".into(),
                    created: "2026-12-01T12:00:00Z".into(),
                    change_cause: None,
                    images: "nginx:1.25".into(),
                    yaml: "image: nginx:1.25\nreplicas: 2\n".into(),
                },
            ]),
        });

        let diff = compute_line_diff(
            &["image: nginx:1.25".into(), "replicas: 2".into()],
            &["image: nginx:1.26".into(), "replicas: 2".into()],
        );
        assert_eq!(
            diff,
            vec![
                DiffLine::Removed("image: nginx:1.25".into()),
                DiffLine::Added("image: nginx:1.26".into()),
                DiffLine::Context("replicas: 2".into()),
            ]
        );

        app.handle_key(KeyEvent::from(KeyCode::Char('f')));
        assert!(matches!(
            app.modal,
            Modal::RevisionHistory { show_full: true, .. }
        ));
        app.handle_key(KeyEvent::from(KeyCode::Char('j')));
        assert!(matches!(
            app.modal,
            Modal::RevisionHistory { selected: 1, .. }
        ));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::None));
    }

    #[tokio::test]
    async fn overview_filters_clusters_and_issues() {
        let mut app = test_app();
        app.screen = Screen::Overview;
        app.focus = Focus::Main;
        app.issues_by_ctx.insert(
            "ctx".into(),
            vec![
                crate::core::health::Issue {
                    group: "".into(),
                    kind: "Pod".into(),
                    namespace: Some("default".into()),
                    name: "api-crash".into(),
                    reason: "CrashLoopBackOff".into(),
                    since: Some("2026-12-02T20:20:00Z".into()),
                    severity: crate::core::health::Severity::Error,
                },
                crate::core::health::Issue {
                    group: "apps".into(),
                    kind: "Deployment".into(),
                    namespace: Some("ops".into()),
                    name: "worker".into(),
                    reason: "0/1 ready".into(),
                    since: None,
                    severity: crate::core::health::Severity::Warn,
                },
            ],
        );

        app.handle_key(KeyEvent::from(KeyCode::Char('/')));
        for ch in "crash".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert_eq!(app.filtered_issues().len(), 1);
        assert_eq!(app.filtered_issues()[0].issue.name, "api-crash");
        assert!(app.overview_contexts().is_empty());

        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert_eq!(app.filtered_issues().len(), 2);
        assert!(!app.overview_contexts().is_empty());

        app.handle_key(KeyEvent::from(KeyCode::Char('z')));
        assert!(app.overview_fullscreen);
        app.handle_key(KeyEvent::from(KeyCode::Char('w')));
        assert!(!app.overview_wrap);
    }

    #[tokio::test]
    async fn overview_space_multi_selects_and_enter_opens_selected() {
        let mut app = test_app();
        app.contexts = vec![
            crate::core::kubeconfig::ContextInfo {
                name: "c1".into(),
                cluster: "c1".into(),
                user: Some("u1".into()),
                namespace: None,
                source: "cfg".into(),
                server: Some("https://c1".into()),
                is_current: true,
            },
            crate::core::kubeconfig::ContextInfo {
                name: "c2".into(),
                cluster: "c2".into(),
                user: Some("u2".into()),
                namespace: None,
                source: "cfg".into(),
                server: Some("https://c2".into()),
                is_current: false,
            },
        ];
        app.selected_contexts = vec!["c1".into()];
        app.screen = Screen::Overview;
        app.focus = Focus::Main;
        app.overview_pane = OverviewPane::Clusters;
        app.overview_cluster_cursor = 1;

        // Space toggles c2 while staying on Overview
        app.handle_key(KeyEvent::from(KeyCode::Char(' ')));
        assert_eq!(app.screen, Screen::Overview);
        assert_eq!(app.selected_contexts, vec!["c1".to_string(), "c2".to_string()]);

        // Space can deselect all clusters down to 0
        app.handle_key(KeyEvent::from(KeyCode::Char(' ')));
        app.overview_cluster_cursor = 0;
        app.handle_key(KeyEvent::from(KeyCode::Char(' ')));
        assert!(app.selected_contexts.is_empty());

        // Re-select both and Enter opens Resources with both selected clusters
        app.handle_key(KeyEvent::from(KeyCode::Char(' ')));
        app.overview_cluster_cursor = 1;
        app.handle_key(KeyEvent::from(KeyCode::Char(' ')));
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert_eq!(app.screen, Screen::Resources);
        assert_eq!(app.selected_contexts, vec!["c1".to_string(), "c2".to_string()]);
    }

    #[tokio::test]
    async fn mouse_capture_defaults_on_and_toggles_with_shift_m() {
        let mut app = test_app();
        assert!(app.mouse_capture);
        app.handle_key(KeyEvent::from(KeyCode::Char('M')));
        assert!(!app.mouse_capture);
        app.handle_key(KeyEvent::from(KeyCode::Char('M')));
        assert!(app.mouse_capture);
    }

    #[tokio::test]
    async fn palette_matches_short_names_and_plurals() {
        let app = test_app();

        let pv = app.palette_items("pv");
        assert!(matches!(pv.first(), Some(PaletteItem::Kind(k)) if k.kind == "PersistentVolume"));

        let pvc = app.palette_items("pvc");
        assert!(matches!(pvc.first(), Some(PaletteItem::Kind(k)) if k.kind == "PersistentVolumeClaim"));

        let pods = app.palette_items("pods");
        assert!(matches!(pods.first(), Some(PaletteItem::Kind(k)) if k.kind == "Pod"));

        let deploy = app.palette_items("deploy");
        assert!(matches!(deploy.first(), Some(PaletteItem::Kind(k)) if k.kind == "Deployment"));

        let sts = app.palette_items("sts");
        assert!(matches!(sts.first(), Some(PaletteItem::Kind(k)) if k.kind == "StatefulSet"));
    }

    #[tokio::test]
    async fn w_toggles_table_wrap_across_table_screens_and_palette() {
        let mut app = test_app();
        assert!(!app.table_wrap);

        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.handle_key(KeyEvent::from(KeyCode::Char('w')));
        assert!(app.table_wrap);

        app.screen = Screen::Utilization;
        app.handle_key(KeyEvent::from(KeyCode::Char('w')));
        assert!(!app.table_wrap);

        app.screen = Screen::Containers;
        app.containers_view = Some(ContainersViewState {
            context: "ctx".into(),
            namespace: "default".into(),
            pod: "web-0".into(),
            containers: Vec::new(),
            selected: 0,
            loading: false,
            error: None,
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('w')));
        assert!(app.table_wrap);

        app.handle_key(KeyEvent::from(KeyCode::Char(':')));
        for ch in "action wrap".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(!app.table_wrap);
    }

    #[tokio::test]
    async fn shift_arrow_multi_selects_and_non_running_delete_skips_confirm_in_prod() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["prod-cluster".into()];
        let mut map = HashMap::new();
        map.insert(
            "1".into(),
            sample_row("1", "a-done", "default", Health::Neutral, vec!["0/1".into(), "Completed".into()]),
        );
        map.insert(
            "2".into(),
            sample_row("2", "b-fail", "default", Health::Error, vec!["0/1".into(), "CrashLoopBackOff".into()]),
        );
        map.insert(
            "3".into(),
            sample_row("3", "c-run", "default", Health::Ok, vec!["1/1".into(), "Running".into()]),
        );
        app.rows_by_ctx.insert("prod-cluster".into(), map);

        // Shift+Down selects rows 0 and 1 (both non-running).
        app.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::SHIFT));
        assert_eq!(app.table_cursor, 1);
        assert_eq!(app.selected_rows.len(), 2);

        // Delete on only non-running rows skips confirmation even in prod!
        app.handle_key(KeyEvent::from(KeyCode::Char('D')));
        assert!(matches!(app.modal, Modal::None));
        assert!(app.selected_rows.is_empty());

        // Shift+Down twice selects rows 1 and 2 (includes a Running pod in prod) -> requires typing DELETE.
        app.handle_key(KeyEvent::new(KeyCode::Down, KeyModifiers::SHIFT));
        assert_eq!(app.table_cursor, 2);
        assert_eq!(app.selected_rows.len(), 2);
        app.handle_key(KeyEvent::from(KeyCode::Delete));
        assert!(matches!(
            app.modal,
            Modal::Confirm {
                kind: ConfirmKind::DeleteMany { is_prod: true, ref items },
                ..
            } if items.len() == 2
        ));
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(matches!(app.modal, Modal::None));

        // Esc in table clears multi-selection.
        app.handle_key(KeyEvent::from(KeyCode::Esc));
        assert!(app.selected_rows.is_empty());

        // Single non-running Job in prod also skips confirmation.
        app.active_kind = KindRef {
            group: "batch".into(),
            version: "v1".into(),
            kind: "Job".into(),
            plural: "jobs".into(),
            namespaced: true,
            verbs: vec![],
        };
        let mut jmap = HashMap::new();
        jmap.insert(
            "j1".into(),
            sample_row("j1", "migrate", "default", Health::Ok, vec!["1/1".into(), "Complete".into()]),
        );
        app.rows_by_ctx.insert("prod-cluster".into(), jmap);
        app.table_cursor = 0;
        app.handle_key(KeyEvent::from(KeyCode::Char('D')));
        assert!(matches!(app.modal, Modal::None));
    }

    #[tokio::test]
    async fn ssh_prompt_launches_ssh_for_node_via_shell_key() {
        let mut app = test_app();
        app.screen = Screen::Resources;
        app.focus = Focus::Main;
        app.selected_contexts = vec!["dev-ctx".into()];
        app.active_kind = KindRef {
            group: String::new(),
            version: "v1".into(),
            kind: "Node".into(),
            plural: "nodes".into(),
            namespaced: false,
            verbs: vec![],
        };
        let mut node_map = HashMap::new();
        let mut node_row = sample_row(
            "n1",
            "worker-1",
            "",
            Health::Ok,
            vec!["Ready", "worker", "v1.35.0", "10.0.0.2"],
        );
        node_row.namespace = None;
        node_map.insert("n1".into(), node_row);
        app.rows_by_ctx.insert("dev-ctx".into(), node_map);

        // Pressing 's' on a Node opens SshPrompt seeded with InternalIP and Node name.
        app.handle_key(KeyEvent::from(KeyCode::Char('s')));
        assert!(matches!(
            app.modal,
            Modal::SshPrompt {
                ref node,
                ref addresses,
                loading: true,
                ..
            } if node == "worker-1"
                && addresses.len() == 2
                && addresses[0].address == "10.0.0.2"
                && addresses[1].address == "worker-1"
        ));

        // NodeAddressesLoaded updates addresses while preserving selection.
        app.handle_event(AppEvent::NodeAddressesLoaded {
            context: "dev-ctx".into(),
            node: "worker-1".into(),
            result: Ok(vec![
                k8s::NodeAddress {
                    kind: "InternalIP".into(),
                    address: "10.0.0.2".into(),
                },
                k8s::NodeAddress {
                    kind: "ExternalIP".into(),
                    address: "203.0.113.10".into(),
                },
            ]),
        });
        assert!(matches!(
            app.modal,
            Modal::SshPrompt {
                ref addresses,
                loading: false,
                ..
            } if addresses.len() == 3 && addresses[1].address == "203.0.113.10"
        ));

        // Tab to User, type "ubuntu", Tab to Extra args, type "-p 2222", Enter -> PendingExternal::Ssh.
        app.handle_key(KeyEvent::from(KeyCode::Tab));
        for ch in "ubuntu".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Tab));
        for ch in "-p 2222".chars() {
            app.handle_key(KeyEvent::from(KeyCode::Char(ch)));
        }
        app.handle_key(KeyEvent::from(KeyCode::Enter));
        assert!(matches!(app.modal, Modal::None));
        assert!(matches!(
            app.pending_external,
            Some(PendingExternal::Ssh { ref target, ref args })
                if target == "ubuntu@10.0.0.2" && args == &vec!["-p".to_string(), "2222".to_string()]
        ));

        // Also works from Utilization -> Nodes pane with 's'.
        app.pending_external = None;
        app.screen = Screen::Utilization;
        app.utilization_pane = UtilizationPane::Nodes;
        app.handle_event(AppEvent::UtilizationLoaded {
            context: "dev-ctx".into(),
            result: Ok(k8s::ClusterUtilization {
                nodes: vec![k8s::NodeUsageEntry {
                    name: "worker-1".into(),
                    cpu_used: Some(0.5),
                    cpu_req: 0.25,
                    cpu_alloc: 2.0,
                    mem_used: Some(1024.0),
                    mem_req: 512.0,
                    mem_alloc: 4096.0,
                    pods: 3,
                }],
                pods: vec![],
                metrics_available: true,
            }),
        });
        app.handle_key(KeyEvent::from(KeyCode::Char('s')));
        assert!(matches!(app.modal, Modal::SshPrompt { ref node, .. } if node == "worker-1"));
    }
}
