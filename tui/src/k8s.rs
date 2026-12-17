use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use futures::{AsyncBufReadExt, StreamExt};
use k8s_openapi::api::apps::v1::{ControllerRevision, DaemonSet, Deployment, ReplicaSet, StatefulSet};
use k8s_openapi::api::batch::v1::{CronJob, Job};
use k8s_openapi::api::core::v1::{Event, Namespace, Node, Pod, Service};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta, OwnerReference};
use kube::Client;
use kube::api::{Api, DeleteParams, DynamicObject, ListParams, LogParams, Patch, PatchParams, PostParams};
use kube::runtime::{WatchStreamExt, watcher};
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;

use crate::core::commands::{dyn_api, kinds_for};
use crate::core::error::{Error, Result};
use crate::core::health::{self, Issue, Scan};
use crate::core::metrics::{parse_bytes, parse_cpu};
use crate::core::rows::{self, Row};
use crate::core::state::{AppState, ForwardInfo, KindRef, StreamHandle};
use crate::core::table::{self, Ev};

const FIELD_MANAGER: &str = "steerglass";
const FLUSH_EVERY: Duration = Duration::from_millis(100);

#[derive(Debug, Clone)]
pub struct ClusterSummary {
    pub version: String,
    pub nodes: usize,
    pub nodes_ready: usize,
    pub pods: Option<i64>,
    pub latency_ms: u128,
}

#[derive(Debug, Clone)]
pub struct NodeUsageEntry {
    pub name: String,
    pub cpu_used: Option<f64>,
    pub cpu_req: f64,
    pub cpu_alloc: f64,
    pub mem_used: Option<f64>,
    pub mem_req: f64,
    pub mem_alloc: f64,
    pub pods: usize,
}

#[derive(Debug, Clone)]
pub struct PodUsageEntry {
    pub namespace: String,
    pub name: String,
    pub node: Option<String>,
    pub cpu_used: Option<f64>,
    pub cpu_req: f64,
    pub cpu_lim: Option<f64>,
    pub mem_used: Option<f64>,
    pub mem_req: f64,
    pub mem_lim: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct ClusterUtilization {
    pub metrics_available: bool,
    pub nodes: Vec<NodeUsageEntry>,
    pub pods: Vec<PodUsageEntry>,
}

#[derive(Debug, Clone)]
pub struct AvailablePort {
    pub port: u16,
    pub name: Option<String>,
    pub protocol: String,
    pub detail: Option<String>,
}

#[derive(Debug)]
pub enum WatchUpdate {
    Upsert {
        generation: u64,
        context: String,
        rows: Vec<Row>,
    },
    Delete {
        generation: u64,
        context: String,
        uids: Vec<String>,
    },
    Synced {
        generation: u64,
        context: String,
        uids: Vec<String>,
    },
    Error {
        generation: u64,
        context: String,
        message: String,
    },
}

#[derive(Debug, Clone)]
pub struct PodContainerInfo {
    pub name: String,
    pub kind: String,
    pub image: String,
    pub state: String,
    pub ready: bool,
    pub restarts: i32,
    pub ports: String,
}

#[derive(Debug, Clone)]
pub struct ControlledPodInfo {
    pub name: String,
    pub phase: String,
    pub ready: String,
    pub restarts: i32,
    pub node: String,
}

#[derive(Debug, Clone)]
pub struct WorkloadPodsData {
    pub selector: String,
    pub pods: Vec<ControlledPodInfo>,
}

#[derive(Debug, Clone)]
pub struct WorkloadRevision {
    pub revision: i64,
    pub name: String,
    pub created: String,
    pub change_cause: Option<String>,
    pub images: String,
    pub yaml: String,
}

#[derive(Clone, Debug)]
pub struct PodResizeContainer {
    pub name: String,
    pub is_init: bool,
    pub cpu_req: String,
    pub mem_req: String,
    pub cpu_lim: String,
    pub mem_lim: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeAddress {
    pub kind: String,
    pub address: String,
}

pub enum AppEvent {
    SummaryLoaded {
        context: String,
        result: std::result::Result<ClusterSummary, String>,
    },
    UtilizationLoaded {
        context: String,
        result: std::result::Result<ClusterUtilization, String>,
    },
    NodeAddressesLoaded {
        context: String,
        node: String,
        result: std::result::Result<Vec<NodeAddress>, String>,
    },
    PortForwardStarted(std::result::Result<ForwardInfo, String>),
    PortsLoaded {
        context: String,
        namespace: String,
        kind: String,
        name: String,
        result: std::result::Result<Vec<AvailablePort>, String>,
    },
    IssuesLoaded {
        context: String,
        result: std::result::Result<Vec<Issue>, String>,
    },
    ScanFinished {
        context: String,
        result: std::result::Result<Scan, String>,
    },
    NamespacesLoaded {
        result: std::result::Result<Vec<String>, String>,
    },
    KindsLoaded {
        context: String,
        result: std::result::Result<Vec<KindRef>, String>,
    },
    Watch(WatchUpdate),
    YamlLoaded {
        context: String,
        name: String,
        namespace: Option<String>,
        kind: KindRef,
        result: std::result::Result<(String, Vec<String>), String>,
    },
    DescribeLoaded {
        context: String,
        name: String,
        namespace: Option<String>,
        kind: KindRef,
        result: std::result::Result<String, String>,
    },
    ResourceEventsLoaded {
        context: String,
        kind: KindRef,
        namespace: Option<String>,
        name: String,
        result: std::result::Result<Vec<String>, String>,
    },
    ClusterEventsLoaded {
        result: std::result::Result<Vec<String>, String>,
    },
    ContainersLoaded {
        context: String,
        namespace: String,
        pod: String,
        containers: Vec<String>,
        running_containers: Vec<String>,
    },
    PodContainersLoaded {
        context: String,
        namespace: String,
        pod: String,
        result: std::result::Result<Vec<PodContainerInfo>, String>,
    },
    PodResizeLoaded {
        context: String,
        namespace: String,
        pod: String,
        result: std::result::Result<Vec<PodResizeContainer>, String>,
    },
    WorkloadPodsLoaded {
        context: String,
        namespace: String,
        kind: String,
        name: String,
        result: std::result::Result<WorkloadPodsData, String>,
    },
    RevisionsLoaded {
        context: String,
        namespace: String,
        kind: String,
        name: String,
        result: std::result::Result<Vec<WorkloadRevision>, String>,
    },
    LogLine {
        generation: u64,
        line: String,
    },
    LogError {
        generation: u64,
        message: String,
    },
    ActionDone {
        message: std::result::Result<String, String>,
        refresh_yaml: bool,
    },
}

pub fn builtin_kinds() -> Vec<KindRef> {
    let defs: &[(&str, &str, &str, &str, bool)] = &[
        ("", "v1", "Pod", "pods", true),
        ("apps", "v1", "Deployment", "deployments", true),
        ("apps", "v1", "StatefulSet", "statefulsets", true),
        ("apps", "v1", "DaemonSet", "daemonsets", true),
        ("apps", "v1", "ReplicaSet", "replicasets", true),
        ("batch", "v1", "Job", "jobs", true),
        ("batch", "v1", "CronJob", "cronjobs", true),
        ("", "v1", "Service", "services", true),
        ("networking.k8s.io", "v1", "Ingress", "ingresses", true),
        ("", "v1", "ConfigMap", "configmaps", true),
        ("", "v1", "Secret", "secrets", true),
        ("", "v1", "PersistentVolumeClaim", "persistentvolumeclaims", true),
        ("", "v1", "PersistentVolume", "persistentvolumes", false),
        ("", "v1", "Node", "nodes", false),
        ("", "v1", "Namespace", "namespaces", false),
        ("", "v1", "Event", "events", true),
        ("autoscaling", "v2", "HorizontalPodAutoscaler", "horizontalpodautoscalers", true),
        ("", "v1", "ServiceAccount", "serviceaccounts", true),
        ("", "v1", "Endpoints", "endpoints", true),
        ("", "v1", "ResourceQuota", "resourcequotas", true),
        ("", "v1", "LimitRange", "limitranges", true),
    ];
    defs.iter()
        .map(|(g, v, k, p, ns)| KindRef {
            group: (*g).into(),
            version: (*v).into(),
            kind: (*k).into(),
            plural: (*p).into(),
            namespaced: *ns,
            verbs: vec![],
        })
        .collect()
}

async fn node_counts(client: &Client) -> Result<(usize, usize)> {
    let req = http::Request::get("/api/v1/nodes?includeObject=None")
        .header(
            http::header::ACCEPT,
            "application/json;as=Table;v=v1;g=meta.k8s.io, application/json",
        )
        .body(Vec::new())
        .map_err(|e| Error::msg(e.to_string()))?;
    let table: Value = client.request(req).await?;
    let status_col = table["columnDefinitions"]
        .as_array()
        .and_then(|cols| cols.iter().position(|c| c["name"] == "Status"));
    let (Some(col), Some(rows)) = (status_col, table["rows"].as_array()) else {
        let list = Api::<Node>::all(client.clone()).list(&ListParams::default()).await?;
        let ready = list
            .items
            .iter()
            .filter(|n| {
                n.status
                    .as_ref()
                    .and_then(|s| s.conditions.as_ref())
                    .is_some_and(|cs| cs.iter().any(|c| c.type_ == "Ready" && c.status == "True"))
            })
            .count();
        return Ok((list.items.len(), ready));
    };
    let ready = rows
        .iter()
        .filter(|r| r["cells"][col].as_str().is_some_and(|s| s.split(',').any(|p| p == "Ready")))
        .count();
    Ok((rows.len(), ready))
}

pub fn spawn_summary(state: Arc<AppState>, context: String, tx: UnboundedSender<AppEvent>) {
    tokio::spawn(async move {
        let fut = async {
            let client = state.client(&context).await?;
            let started = std::time::Instant::now();
            let info = client.apiserver_version().await?;
            let latency_ms = started.elapsed().as_millis();

            let pods_api: Api<Pod> = Api::all(client.clone());
            let one = ListParams::default().limit(1);
            let (nodes, pods) = tokio::join!(node_counts(&client), pods_api.list_metadata(&one));
            let (nodes_total, nodes_ready) = nodes.unwrap_or((0, 0));
            let pods = pods
                .ok()
                .map(|l| l.metadata.remaining_item_count.unwrap_or(0) + l.items.len() as i64);
            Ok::<_, Error>(ClusterSummary {
                version: info.git_version,
                nodes: nodes_total,
                nodes_ready,
                pods,
                latency_ms,
            })
        };
        let result = match tokio::time::timeout(Duration::from_secs(15), fut).await {
            Ok(Ok(s)) => Ok(s),
            Ok(Err(e)) => {
                state.forget_client(&context);
                Err(e.to_string())
            }
            Err(_) => {
                state.forget_client(&context);
                Err("timed out".into())
            }
        };
        let _ = tx.send(AppEvent::SummaryLoaded { context, result });
    });
}

pub fn spawn_issues(state: Arc<AppState>, context: String, tx: UnboundedSender<AppEvent>) {
    tokio::spawn(async move {
        let fut = async {
            let client = state.client(&context).await?;
            health::quick(&client).await
        };
        let result = match tokio::time::timeout(Duration::from_secs(30), fut).await {
            Ok(r) => r.map_err(|e| e.to_string()),
            Err(_) => Err("timed out".into()),
        };
        let _ = tx.send(AppEvent::IssuesLoaded { context, result });
    });
}

pub fn spawn_scan(state: Arc<AppState>, context: String, tx: UnboundedSender<AppEvent>) {
    tokio::spawn(async move {
        let result = match tokio::time::timeout(Duration::from_secs(120), health::scan(&state, &context)).await {
            Ok(r) => r.map_err(|e| e.to_string()),
            Err(_) => Err("scan timed out".into()),
        };
        let _ = tx.send(AppEvent::ScanFinished { context, result });
    });
}

pub fn spawn_namespaces(state: Arc<AppState>, context: String, tx: UnboundedSender<AppEvent>) {
    tokio::spawn(async move {
        let fut = async {
            let client = state.client(&context).await?;
            let api: Api<Namespace> = Api::all(client);
            match api.list_metadata(&ListParams::default()).await {
                Ok(list) => {
                    let mut names: Vec<String> = list.items.into_iter().filter_map(|n| n.metadata.name).collect();
                    names.sort();
                    Ok(names)
                }
                Err(kube::Error::Api(s)) if s.code == 403 => {
                    Ok(state.default_namespace(&context).into_iter().collect())
                }
                Err(e) => Err(Error::from(e)),
            }
        };
        let result = fut.await.map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::NamespacesLoaded { result });
    });
}

pub fn spawn_kinds(state: Arc<AppState>, context: String, tx: UnboundedSender<AppEvent>) {
    tokio::spawn(async move {
        let result = kinds_for(&state, &context, false)
            .await
            .map(|arc| arc.as_ref().clone())
            .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::KindsLoaded { context, result });
    });
}

fn object_row(group: &str, kind: &str, mut obj: DynamicObject) -> Row {
    obj.metadata.managed_fields = None;
    let mut map = match obj.data {
        Value::Object(m) => m,
        _ => serde_json::Map::new(),
    };
    if let Ok(meta) = serde_json::to_value(&obj.metadata) {
        map.insert("metadata".into(), meta);
    }
    rows::to_row(group, kind, &Value::Object(map))
}

async fn forward_rows(
    mut rx: futures::channel::mpsc::Receiver<Ev>,
    generation: u64,
    context: String,
    tx: UnboundedSender<AppEvent>,
) {
    let mut upserts: HashMap<String, Row> = HashMap::new();
    let mut deletes: HashSet<String> = HashSet::new();
    let mut sent: HashMap<String, Row> = HashMap::new();
    let mut init_uids: Option<HashSet<String>> = None;
    let mut tick = tokio::time::interval(FLUSH_EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let flush = |upserts: &mut HashMap<String, Row>,
                 deletes: &mut HashSet<String>,
                 sent: &mut HashMap<String, Row>|
     -> bool {
        if !upserts.is_empty() {
            let rows: Vec<Row> = upserts.drain().map(|(_, r)| r).collect();
            for r in &rows {
                sent.insert(r.uid.clone(), r.clone());
            }
            if tx
                .send(AppEvent::Watch(WatchUpdate::Upsert {
                    generation,
                    context: context.clone(),
                    rows,
                }))
                .is_err()
            {
                return false;
            }
        }
        if !deletes.is_empty() {
            let uids: Vec<String> = deletes.drain().collect();
            for u in &uids {
                sent.remove(u);
            }
            if tx
                .send(AppEvent::Watch(WatchUpdate::Delete {
                    generation,
                    context: context.clone(),
                    uids,
                }))
                .is_err()
            {
                return false;
            }
        }
        true
    };

    loop {
        tokio::select! {
            ev = rx.next() => {
                let Some(ev) = ev else { break };
                match ev {
                    Ev::Init => init_uids = Some(HashSet::new()),
                    Ev::Row(row) => {
                        if let Some(set) = init_uids.as_mut() {
                            set.insert(row.uid.clone());
                        }
                        deletes.remove(&row.uid);
                        if sent.get(&row.uid) == Some(&row) {
                            upserts.remove(&row.uid);
                        } else {
                            upserts.insert(row.uid.clone(), row);
                        }
                    }
                    Ev::InitDone => {
                        if let Some(seen) = init_uids.as_ref() {
                            sent.retain(|uid, _| seen.contains(uid));
                        }
                        if !flush(&mut upserts, &mut deletes, &mut sent) { break }
                        let uids = init_uids.take().unwrap_or_default().into_iter().collect();
                        if tx.send(AppEvent::Watch(WatchUpdate::Synced {
                            generation,
                            context: context.clone(),
                            uids,
                        })).is_err() { break }
                    }
                    Ev::Delete(uid) => {
                        upserts.remove(&uid);
                        deletes.insert(uid);
                    }
                    Ev::Error(message) => {
                        if tx.send(AppEvent::Watch(WatchUpdate::Error {
                            generation,
                            context: context.clone(),
                            message,
                        })).is_err() { break }
                    }
                }
            }
            _ = tick.tick() => {
                if !flush(&mut upserts, &mut deletes, &mut sent) { break }
            }
        }
    }
}

pub fn spawn_watch(
    state: Arc<AppState>,
    generation: u64,
    context: String,
    kind: KindRef,
    namespace: Option<String>,
    label_selector: Option<String>,
    tx: UnboundedSender<AppEvent>,
) -> tokio::task::AbortHandle {
    let handle = tokio::spawn(async move {
        let client = match state.client(&context).await {
            Ok(c) => c,
            Err(e) => {
                let _ = tx.send(AppEvent::Watch(WatchUpdate::Error {
                    generation,
                    context,
                    message: e.to_string(),
                }));
                return;
            }
        };

        let ns = if kind.namespaced {
            namespace.as_deref().filter(|s| !s.is_empty())
        } else {
            None
        };
        let api = dyn_api(client.clone(), &kind, ns);
        let url = api.resource_url().to_string();

        let (mut ev_tx, ev_rx) = futures::channel::mpsc::channel(1024);
        let fwd = tokio::spawn(forward_rows(ev_rx, generation, context, tx));

        if rows::uses_table(&kind.group, &kind.kind) {
            let target = table::Target {
                client: api.clone().into_client(),
                url: &url,
                group: &kind.group,
                kind: &kind.kind,
                labels: label_selector.as_deref(),
                fields: None,
            };
            if table::run(target, ev_tx.clone()).await == table::Outcome::Closed {
                fwd.abort();
                return;
            }
        }

        let mut cfg = watcher::Config::default().page_size(500);
        if let Some(sel) = &label_selector {
            cfg = cfg.labels(sel);
        }
        let mut stream = watcher(api, cfg)
            .default_backoff()
            .boxed();
        while let Some(ev) = stream.next().await {
            use futures::SinkExt;
            let msg = match ev {
                Ok(watcher::Event::Init) => Ev::Init,
                Ok(watcher::Event::InitApply(obj)) | Ok(watcher::Event::Apply(obj)) => {
                    Ev::Row(object_row(&kind.group, &kind.kind, obj))
                }
                Ok(watcher::Event::InitDone) => Ev::InitDone,
                Ok(watcher::Event::Delete(obj)) => Ev::Delete(match obj.metadata.uid {
                    Some(uid) => uid,
                    None => format!(
                        "{}/{}",
                        obj.metadata.namespace.unwrap_or_default(),
                        obj.metadata.name.unwrap_or_default()
                    ),
                }),
                Err(e) => Ev::Error(match e {
                    watcher::Error::InitialListFailed(k)
                    | watcher::Error::WatchStartFailed(k)
                    | watcher::Error::WatchFailed(k) => Error::from(k).to_string(),
                    watcher::Error::WatchError(st) => format!("{} ({})", st.message, st.reason),
                    other => other.to_string(),
                }),
            };
            if ev_tx.send(msg).await.is_err() {
                break;
            }
        }
        fwd.abort();
    });
    handle.abort_handle()
}

pub fn spawn_yaml(
    state: Arc<AppState>,
    context: String,
    kind: KindRef,
    namespace: Option<String>,
    name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let api = dyn_api(state.client(&context).await?, &kind, namespace.as_deref());
            let obj = api.get(&name).await?;
            let mut v = serde_json::to_value(obj)?;
            let managed_lines = format_managed_fields(&v);
            if let Some(meta) = v.get_mut("metadata").and_then(|m| m.as_object_mut()) {
                meta.remove("managedFields");
            }
            Ok::<_, Error>((serde_yaml::to_string(&v)?, managed_lines))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::YamlLoaded {
            context,
            name,
            namespace,
            kind,
            result: res,
        });
    });
}

struct DescribeTempKubeconfig(Option<std::path::PathBuf>);

impl Drop for DescribeTempKubeconfig {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub fn format_events_lines(mut items: Vec<Event>, include_object: bool) -> Vec<String> {
    let event_ts = |e: &Event| -> String {
        e.last_timestamp
            .as_ref()
            .map(|t| t.0.to_string())
            .or_else(|| e.event_time.as_ref().map(|t| t.0.to_string()))
            .or_else(|| e.metadata.creation_timestamp.as_ref().map(|t| t.0.to_string()))
            .unwrap_or_default()
    };
    items.sort_by(|a, b| event_ts(b).cmp(&event_ts(a)));
    if items.is_empty() {
        return vec!["No recent events. Kubernetes keeps events for about an hour.".into()];
    }
    let now = chrono::Utc::now();
    items
        .into_iter()
        .map(|e| {
            let ts = event_ts(&e);
            let age = chrono::DateTime::parse_from_rfc3339(&ts)
                .map(|dt| {
                    let secs = now.signed_duration_since(dt.with_timezone(&chrono::Utc)).num_seconds().max(0);
                    if secs < 60 {
                        format!("{secs}s")
                    } else if secs < 3600 {
                        format!("{}m", secs / 60)
                    } else if secs < 86400 {
                        format!("{}h", secs / 3600)
                    } else {
                        format!("{}d", secs / 86400)
                    }
                })
                .unwrap_or_else(|_| "-".into());
            let typ = e.type_.unwrap_or_else(|| "Normal".into());
            let reason = e.reason.unwrap_or_else(|| "-".into());
            let count = e.count.unwrap_or(1);
            let count_tag = if count > 1 { format!(" (x{count})") } else { String::new() };
            let src = e
                .source
                .and_then(|s| s.component)
                .or(e.reporting_component)
                .unwrap_or_default();
            let obj_part = if include_object {
                let kind = e.involved_object.kind.unwrap_or_default();
                let name = e.involved_object.name.unwrap_or_default();
                match e.involved_object.namespace.as_deref() {
                    Some(ns) if !ns.is_empty() => format!("  {ns}/{kind}/{name}"),
                    _ => format!("  {kind}/{name}"),
                }
            } else {
                String::new()
            };
            let msg = e.message.unwrap_or_default().replace('\n', " ");
            if src.is_empty() {
                format!("{age:>4}  {typ:<7}{obj_part}  {reason}{count_tag}  {msg}")
            } else {
                format!("{age:>4}  {typ:<7}{obj_part}  {reason}{count_tag}  [{src}]  {msg}")
            }
        })
        .collect()
}

pub fn spawn_resource_events(
    state: Arc<AppState>,
    context: String,
    kind: KindRef,
    namespace: Option<String>,
    name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let client = state.client(&context).await?;
            let api: Api<Event> = match namespace.as_deref() {
                Some(ns) if !ns.is_empty() => Api::namespaced(client, ns),
                _ => Api::all(client),
            };
            let lp = ListParams::default()
                .fields(&format!("involvedObject.name={name},involvedObject.kind={}", kind.kind));
            let list = api.list(&lp).await?;
            Ok::<_, Error>(format_events_lines(list.items, false))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ResourceEventsLoaded {
            context,
            kind,
            namespace,
            name,
            result: res,
        });
    });
}

pub fn spawn_cluster_events(
    state: Arc<AppState>,
    contexts: Vec<String>,
    namespace: Option<String>,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let mut all_items: Vec<Event> = Vec::new();
            for ctx in &contexts {
                let client = state.client(ctx).await?;
                let api: Api<Event> = match namespace.as_deref() {
                    Some(ns) if !ns.is_empty() => Api::namespaced(client, ns),
                    _ => Api::all(client),
                };
                let list = api.list(&ListParams::default()).await?;
                all_items.extend(list.items);
            }
            Ok::<_, Error>(format_events_lines(all_items, true))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ClusterEventsLoaded { result: res });
    });
}

pub fn spawn_describe(
    state: Arc<AppState>,
    context: String,
    kind: KindRef,
    namespace: Option<String>,
    name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let mut cmd = tokio::process::Command::new("kubectl");
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let tmp = std::env::temp_dir().join(format!(
                "steerglass-describe-{}-{nanos}.yaml",
                std::process::id()
            ));
            let yaml = {
                let kc = state.kubeconfig.read();
                serde_yaml::to_string(&*kc).map_err(|e| e.to_string())?
            };
            #[cfg(unix)]
            {
                use std::io::Write;
                use std::os::unix::fs::OpenOptionsExt;
                let mut f = std::fs::OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .mode(0o600)
                    .open(&tmp)
                    .map_err(|e| e.to_string())?;
                f.write_all(yaml.as_bytes()).map_err(|e| e.to_string())?;
            }
            #[cfg(not(unix))]
            {
                std::fs::write(&tmp, yaml).map_err(|e| e.to_string())?;
            }
            let _guard = DescribeTempKubeconfig(Some(tmp.clone()));
            let resource = if kind.group.is_empty() {
                kind.plural.clone()
            } else {
                format!("{}.{}", kind.plural, kind.group)
            };
            cmd.arg("--kubeconfig")
                .arg(&tmp)
                .arg("--context")
                .arg(&context)
                .arg("describe")
                .arg(&resource)
                .arg(&name);
            if let Some(ns) = &namespace {
                cmd.arg("-n").arg(ns);
            }
            let out = cmd
                .output()
                .await
                .map_err(|e| format!("Failed to run kubectl describe: {e}"))?;
            if out.status.success() {
                Ok(String::from_utf8_lossy(&out.stdout).into_owned())
            } else {
                let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
                if err.is_empty() {
                    Err(format!("kubectl describe exited with {}", out.status))
                } else {
                    Err(err)
                }
            }
        }
        .await;
        let _ = tx.send(AppEvent::DescribeLoaded {
            context,
            name,
            namespace,
            kind,
            result: res,
        });
    });
}

pub fn spawn_pod_containers(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    pod_name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let client = state.client(&context).await?;
            let api: Api<Pod> = Api::namespaced(client, &namespace);
            let pod = api.get(&pod_name).await?;
            let mut out = Vec::new();
            let status = pod.status.as_ref();
            let format_state = |cs: Option<&k8s_openapi::api::core::v1::ContainerStatus>| -> (String, bool, i32) {
                let Some(cs) = cs else {
                    return ("Unknown".into(), false, 0);
                };
                let state_str = if let Some(st) = &cs.state {
                    if st.running.is_some() {
                        "Running".into()
                    } else if let Some(w) = &st.waiting {
                        match &w.reason {
                            Some(r) if !r.is_empty() => format!("Waiting ({r})"),
                            _ => "Waiting".into(),
                        }
                    } else if let Some(t) = &st.terminated {
                        match &t.reason {
                            Some(r) if !r.is_empty() => format!("Terminated ({r}, exit {})", t.exit_code),
                            _ => format!("Terminated (exit {})", t.exit_code),
                        }
                    } else {
                        "Unknown".into()
                    }
                } else {
                    "Unknown".into()
                };
                (state_str, cs.ready, cs.restart_count)
            };
            let format_ports = |ports: Option<&Vec<k8s_openapi::api::core::v1::ContainerPort>>| -> String {
                ports
                    .map(|ps| {
                        ps.iter()
                            .map(|p| {
                                let proto = p.protocol.as_deref().unwrap_or("TCP");
                                format!("{}/{proto}", p.container_port)
                            })
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                    .unwrap_or_default()
            };
            if let Some(spec) = &pod.spec {
                let reg_statuses = status.and_then(|s| s.container_statuses.as_ref());
                for c in &spec.containers {
                    let cs = reg_statuses.and_then(|v| v.iter().find(|x| x.name == c.name));
                    let (st, ready, restarts) = format_state(cs);
                    out.push(PodContainerInfo {
                        name: c.name.clone(),
                        kind: "container".into(),
                        image: c.image.clone().unwrap_or_default(),
                        state: st,
                        ready,
                        restarts,
                        ports: format_ports(c.ports.as_ref()),
                    });
                }
                let init_statuses = status.and_then(|s| s.init_container_statuses.as_ref());
                for c in spec.init_containers.as_deref().unwrap_or_default() {
                    let cs = init_statuses.and_then(|v| v.iter().find(|x| x.name == c.name));
                    let (st, ready, restarts) = format_state(cs);
                    out.push(PodContainerInfo {
                        name: c.name.clone(),
                        kind: "init".into(),
                        image: c.image.clone().unwrap_or_default(),
                        state: st,
                        ready,
                        restarts,
                        ports: format_ports(c.ports.as_ref()),
                    });
                }
                let eph_statuses = status.and_then(|s| s.ephemeral_container_statuses.as_ref());
                for c in spec.ephemeral_containers.as_deref().unwrap_or_default() {
                    let cs = eph_statuses.and_then(|v| v.iter().find(|x| x.name == c.name));
                    let (st, ready, restarts) = format_state(cs);
                    out.push(PodContainerInfo {
                        name: c.name.clone(),
                        kind: "ephemeral".into(),
                        image: c.image.clone().unwrap_or_default(),
                        state: st,
                        ready,
                        restarts,
                        ports: format_ports(c.ports.as_ref()),
                    });
                }
            }
            Ok::<_, Error>(out)
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::PodContainersLoaded {
            context,
            namespace,
            pod: pod_name,
            result: res,
        });
    });
}

fn is_container_running(
    statuses: Option<&Vec<k8s_openapi::api::core::v1::ContainerStatus>>,
    name: &str,
) -> bool {
    statuses
        .and_then(|v| v.iter().find(|cs| cs.name == name))
        .and_then(|cs| cs.state.as_ref())
        .and_then(|st| st.running.as_ref())
        .is_some()
}

pub fn extract_pod_containers(pod: &Pod) -> (Vec<String>, Vec<String>) {
    let mut names = Vec::new();
    let mut running = Vec::new();
    let status = pod.status.as_ref();
    if let Some(spec) = &pod.spec {
        let reg_statuses = status.and_then(|s| s.container_statuses.as_ref());
        for c in &spec.containers {
            names.push(c.name.clone());
            if is_container_running(reg_statuses, &c.name) {
                running.push(c.name.clone());
            }
        }
        let init_statuses = status.and_then(|s| s.init_container_statuses.as_ref());
        for c in spec.init_containers.as_deref().unwrap_or_default() {
            names.push(c.name.clone());
            if is_container_running(init_statuses, &c.name) {
                running.push(c.name.clone());
            }
        }
        let eph_statuses = status.and_then(|s| s.ephemeral_container_statuses.as_ref());
        for c in spec.ephemeral_containers.as_deref().unwrap_or_default() {
            names.push(c.name.clone());
            if is_container_running(eph_statuses, &c.name) {
                running.push(c.name.clone());
            }
        }
    }
    (names, running)
}

pub fn spawn_containers(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    pod_name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let Ok(client) = state.client(&context).await else {
            return;
        };
        let api: Api<Pod> = Api::namespaced(client, &namespace);
        if let Ok(pod) = api.get(&pod_name).await {
            let (names, running_containers) = extract_pod_containers(&pod);
            let _ = tx.send(AppEvent::ContainersLoaded {
                context,
                namespace,
                pod: pod_name,
                containers: names,
                running_containers,
            });
        }
    });
}

pub fn spawn_logs(
    state: Arc<AppState>,
    generation: u64,
    context: String,
    namespace: String,
    pod: String,
    container: Option<String>,
    follow: bool,
    timestamps: bool,
    tx: UnboundedSender<AppEvent>,
) -> tokio::task::AbortHandle {
    let handle = tokio::spawn(async move {
        let client = match state.client(&context).await {
            Ok(c) => c,
            Err(e) => {
                let _ = tx.send(AppEvent::LogError {
                    generation,
                    message: e.to_string(),
                });
                return;
            }
        };
        let api: Api<Pod> = Api::namespaced(client, &namespace);
        let lp = LogParams {
            container,
            follow,
            timestamps,
            tail_lines: Some(500),
            ..Default::default()
        };
        match api.log_stream(&pod, &lp).await {
            Ok(stream) => {
                let mut lines = stream.lines();
                while let Some(res) = lines.next().await {
                    match res {
                        Ok(line) => {
                            if tx.send(AppEvent::LogLine { generation, line }).is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(AppEvent::LogError {
                                generation,
                                message: e.to_string(),
                            });
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                let _ = tx.send(AppEvent::LogError {
                    generation,
                    message: Error::from(e).to_string(),
                });
            }
        }
    });
    handle.abort_handle()
}

pub fn spawn_delete(
    state: Arc<AppState>,
    context: String,
    kind: KindRef,
    namespace: Option<String>,
    name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let api = dyn_api(state.client(&context).await?, &kind, namespace.as_deref());
            api.delete(&name, &DeleteParams::default()).await?;
            Ok::<_, Error>(format!("Deleted {} {}", kind.kind, name))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ActionDone {
            message: res,
            refresh_yaml: false,
        });
    });
}

pub fn is_restartable(kind: &KindRef) -> bool {
    matches!(
        (kind.group.as_str(), kind.kind.as_str()),
        ("apps" | "extensions", "Deployment" | "StatefulSet" | "DaemonSet")
            | ("argoproj.io", "Rollout")
            | ("apps.openshift.io", "DeploymentConfig")
            | ("apps.kruise.io", "CloneSet" | "StatefulSet" | "DaemonSet")
            | ("serving.knative.dev", "Service")
    )
}

pub fn restart_patch(kind: &KindRef, now: &str) -> Value {
    if kind.group == "argoproj.io" && kind.kind == "Rollout" {
        json!({"spec": {"restartAt": now}})
    } else {
        json!({"spec": {"template": {"metadata": {"annotations": {"kubectl.kubernetes.io/restartedAt": now}}}}})
    }
}

pub fn spawn_restart(
    state: Arc<AppState>,
    context: String,
    kind: KindRef,
    namespace: Option<String>,
    name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let api = dyn_api(state.client(&context).await?, &kind, namespace.as_deref());
            let now = chrono::Utc::now().to_rfc3339();
            let patch = restart_patch(&kind, &now);
            api.patch(
                &name,
                &PatchParams {
                    field_manager: Some(FIELD_MANAGER.into()),
                    ..Default::default()
                },
                &Patch::Merge(&patch),
            )
            .await?;
            Ok::<_, Error>(format!("Restarted {} {}", kind.kind, name))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ActionDone {
            message: res,
            refresh_yaml: false,
        });
    });
}

pub fn spawn_scale(
    state: Arc<AppState>,
    context: String,
    kind: KindRef,
    namespace: Option<String>,
    name: String,
    replicas: i32,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let api = dyn_api(state.client(&context).await?, &kind, namespace.as_deref());
            let patch = json!({"spec": {"replicas": replicas}});
            api.patch(
                &name,
                &PatchParams {
                    field_manager: Some(FIELD_MANAGER.into()),
                    ..Default::default()
                },
                &Patch::Merge(&patch),
            )
            .await?;
            Ok::<_, Error>(format!("Scaled {} {} to {}", kind.kind, name, replicas))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ActionDone {
            message: res,
            refresh_yaml: false,
        });
    });
}

pub fn spawn_cordon(
    state: Arc<AppState>,
    context: String,
    name: String,
    cordon: bool,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let kind = KindRef {
                group: String::new(),
                version: "v1".into(),
                kind: "Node".into(),
                plural: "nodes".into(),
                namespaced: false,
                verbs: vec![],
            };
            let api = dyn_api(state.client(&context).await?, &kind, None);
            let patch = json!({"spec": {"unschedulable": cordon}});
            api.patch(
                &name,
                &PatchParams {
                    field_manager: Some(FIELD_MANAGER.into()),
                    ..Default::default()
                },
                &Patch::Merge(&patch),
            )
            .await?;
            let verb = if cordon { "Cordoned" } else { "Uncordoned" };
            Ok::<_, Error>(format!("{verb} node {name}"))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ActionDone {
            message: res,
            refresh_yaml: false,
        });
    });
}

pub fn build_job_from_cronjob(cj: &CronJob, name: &str, namespace: &str) -> Job {
    let tmpl = &cj.spec.job_template;
    let tmpl_meta = tmpl.metadata.clone().unwrap_or_default();
    let mut annotations = tmpl_meta.annotations.unwrap_or_default();
    annotations.insert("cronjob.kubernetes.io/instantiate".into(), "manual".into());
    let owner_references = cj.metadata.uid.as_ref().map(|uid| {
        vec![OwnerReference {
            api_version: "batch/v1".into(),
            kind: "CronJob".into(),
            name: name.to_string(),
            uid: uid.clone(),
            controller: Some(true),
            block_owner_deletion: Some(true),
        }]
    });
    Job {
        metadata: ObjectMeta {
            generate_name: Some(format!("{name}-manual-")),
            namespace: Some(namespace.to_string()),
            labels: tmpl_meta.labels,
            annotations: Some(annotations),
            owner_references,
            ..Default::default()
        },
        spec: tmpl.spec.clone(),
        status: None,
    }
}

pub fn spawn_trigger_cronjob(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let client = state.client(&context).await?;
            let cj = Api::<CronJob>::namespaced(client.clone(), &namespace)
                .get(&name)
                .await?;
            let job = build_job_from_cronjob(&cj, &name, &namespace);
            let created = Api::<Job>::namespaced(client, &namespace)
                .create(&PostParams::default(), &job)
                .await?;
            let job_name = created.metadata.name.unwrap_or_else(|| format!("{name}-manual"));
            Ok::<_, Error>(format!("Triggered CronJob {name} -> Job {job_name}"))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ActionDone {
            message: res,
            refresh_yaml: false,
        });
    });
}

pub fn spawn_suspend_cronjob(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    name: String,
    suspend: bool,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let kind = KindRef {
                group: "batch".into(),
                version: "v1".into(),
                kind: "CronJob".into(),
                plural: "cronjobs".into(),
                namespaced: true,
                verbs: vec![],
            };
            let api = dyn_api(state.client(&context).await?, &kind, Some(&namespace));
            let patch = json!({"spec": {"suspend": suspend}});
            api.patch(
                &name,
                &PatchParams {
                    field_manager: Some(FIELD_MANAGER.into()),
                    ..Default::default()
                },
                &Patch::Merge(&patch),
            )
            .await?;
            let verb = if suspend { "Suspended" } else { "Resumed" };
            Ok::<_, Error>(format!("{verb} CronJob {name}"))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ActionDone {
            message: res,
            refresh_yaml: false,
        });
    });
}

pub fn json_merge_patch(orig: &Value, updated: &Value) -> Value {
    match (orig, updated) {
        (Value::Object(o), Value::Object(u)) => {
            let mut patch = serde_json::Map::new();
            for (k, uv) in u {
                match o.get(k) {
                    Some(ov) if ov == uv => {}
                    Some(ov) if ov.is_object() && uv.is_object() => {
                        patch.insert(k.clone(), json_merge_patch(ov, uv));
                    }
                    _ => {
                        patch.insert(k.clone(), uv.clone());
                    }
                }
            }
            for k in o.keys() {
                if !u.contains_key(k) {
                    patch.insert(k.clone(), Value::Null);
                }
            }
            Value::Object(patch)
        }
        _ => updated.clone(),
    }
}

pub fn extract_pod_resize_patch(orig: &Value, updated: &Value) -> Option<Value> {
    let (Value::Object(om), Value::Object(um)) = (orig, updated) else {
        return None;
    };
    for (k, uv) in um {
        if k != "spec" && om.get(k) != Some(uv) {
            return None;
        }
    }
    for k in om.keys() {
        if k != "spec" && !um.contains_key(k) {
            return None;
        }
    }
    let (Some(Value::Object(os)), Some(Value::Object(us))) = (om.get("spec"), um.get("spec")) else {
        return None;
    };
    let container_keys = ["containers", "initContainers", "ephemeralContainers"];
    for (k, uv) in us {
        if !container_keys.contains(&k.as_str()) && os.get(k) != Some(uv) {
            return None;
        }
    }
    for k in os.keys() {
        if !container_keys.contains(&k.as_str()) && !us.contains_key(k) {
            return None;
        }
    }
    let mut spec_patch = serde_json::Map::new();
    for key in container_keys {
        if os.get(key) == us.get(key) {
            continue;
        }
        let (Some(Value::Array(oa)), Some(Value::Array(ua))) = (os.get(key), us.get(key)) else {
            return None;
        };
        if oa.len() != ua.len() {
            return None;
        }
        let mut changed = Vec::new();
        for (oc, uc) in oa.iter().zip(ua.iter()) {
            if oc == uc {
                continue;
            }
            let (Value::Object(ocm), Value::Object(ucm)) = (oc, uc) else {
                return None;
            };
            let Some(name) = ucm.get("name").and_then(|v| v.as_str()) else {
                return None;
            };
            if ocm.get("name").and_then(|v| v.as_str()) != Some(name) {
                return None;
            }
            for (k, uv) in ucm {
                if k != "resources" && ocm.get(k) != Some(uv) {
                    return None;
                }
            }
            for k in ocm.keys() {
                if k != "resources" && !ucm.contains_key(k) {
                    return None;
                }
            }
            changed.push(serde_json::json!({
                "name": name,
                "resources": ucm.get("resources").cloned().unwrap_or(Value::Null),
            }));
        }
        if !changed.is_empty() {
            spec_patch.insert(key.to_string(), Value::Array(changed));
        }
    }
    if spec_patch.is_empty() {
        None
    } else {
        Some(serde_json::json!({ "spec": Value::Object(spec_patch) }))
    }
}

async fn patch_pod_resize(
    api: &Api<kube::api::DynamicObject>,
    name: &str,
    patch: &Value,
) -> std::result::Result<(), kube::Error> {
    match api
        .patch_subresource("resize", name, &PatchParams::default(), &Patch::Strategic(patch))
        .await
    {
        Ok(_) => Ok(()),
        Err(kube::Error::Api(ae)) if ae.code == 404 || ae.code == 405 => {
            api.patch(name, &PatchParams::default(), &Patch::Strategic(patch))
                .await?;
            Ok(())
        }
        Err(e) => Err(e),
    }
}

pub fn build_resize_patch(c: &PodResizeContainer) -> Value {
    let mut req = serde_json::Map::new();
    if !c.cpu_req.trim().is_empty() {
        req.insert("cpu".into(), Value::String(c.cpu_req.trim().to_string()));
    }
    if !c.mem_req.trim().is_empty() {
        req.insert("memory".into(), Value::String(c.mem_req.trim().to_string()));
    }
    let mut lim = serde_json::Map::new();
    if !c.cpu_lim.trim().is_empty() {
        lim.insert("cpu".into(), Value::String(c.cpu_lim.trim().to_string()));
    }
    if !c.mem_lim.trim().is_empty() {
        lim.insert("memory".into(), Value::String(c.mem_lim.trim().to_string()));
    }
    let mut res = serde_json::Map::new();
    if !req.is_empty() {
        res.insert("requests".into(), Value::Object(req));
    }
    if !lim.is_empty() {
        res.insert("limits".into(), Value::Object(lim));
    }
    let key = if c.is_init { "initContainers" } else { "containers" };
    serde_json::json!({
        "spec": {
            key: [{
                "name": c.name,
                "resources": Value::Object(res),
            }]
        }
    })
}

pub fn spawn_pod_resize_info(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    pod_name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let client = state.client(&context).await?;
            let api: Api<Pod> = Api::namespaced(client, &namespace);
            let pod = api.get(&pod_name).await?;
            let mut out = Vec::new();
            let push_list = |list: &[k8s_openapi::api::core::v1::Container], is_init: bool, out: &mut Vec<PodResizeContainer>| {
                for c in list {
                    let res = c.resources.as_ref();
                    let req = res.and_then(|r| r.requests.as_ref());
                    let lim = res.and_then(|r| r.limits.as_ref());
                    out.push(PodResizeContainer {
                        name: c.name.clone(),
                        is_init,
                        cpu_req: req.and_then(|m| m.get("cpu")).map(|q| q.0.clone()).unwrap_or_default(),
                        mem_req: req.and_then(|m| m.get("memory")).map(|q| q.0.clone()).unwrap_or_default(),
                        cpu_lim: lim.and_then(|m| m.get("cpu")).map(|q| q.0.clone()).unwrap_or_default(),
                        mem_lim: lim.and_then(|m| m.get("memory")).map(|q| q.0.clone()).unwrap_or_default(),
                    });
                }
            };
            if let Some(spec) = &pod.spec {
                push_list(&spec.containers, false, &mut out);
                if let Some(inits) = spec.init_containers.as_deref() {
                    push_list(inits, true, &mut out);
                }
            }
            Ok::<_, Error>(out)
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::PodResizeLoaded {
            context,
            namespace,
            pod: pod_name,
            result: res,
        });
    });
}

pub fn spawn_pod_resize(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    pod_name: String,
    container: PodResizeContainer,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let patch = build_resize_patch(&container);
            let pod_kind = KindRef {
                group: String::new(),
                version: "v1".into(),
                kind: "Pod".into(),
                plural: "pods".into(),
                namespaced: true,
                verbs: Vec::new(),
            };
            let api = dyn_api(state.client(&context).await?, &pod_kind, Some(&namespace));
            patch_pod_resize(&api, &pod_name, &patch).await?;
            Ok::<_, Error>(format!("Resized {pod_name}/{}", container.name))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ActionDone {
            message: res,
            refresh_yaml: true,
        });
    });
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_replace_yaml(
    state: Arc<AppState>,
    context: String,
    kind: KindRef,
    namespace: Option<String>,
    name: String,
    original_yaml: String,
    yaml_text: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let orig: Value = serde_yaml::from_str(&original_yaml)?;
            let updated: Value = serde_yaml::from_str(&yaml_text)?;
            if orig == updated {
                return Ok::<_, Error>("No changes made".into());
            }
            let api = dyn_api(state.client(&context).await?, &kind, namespace.as_deref());
            if kind.group.is_empty() && kind.kind == "Pod" {
                if let Some(resize_patch) = extract_pod_resize_patch(&orig, &updated) {
                    patch_pod_resize(&api, &name, &resize_patch).await?;
                    return Ok::<_, Error>(format!("Resized Pod {name}"));
                }
            }
            let diff = json_merge_patch(&orig, &updated);
            if diff.as_object().is_some_and(|m| m.is_empty()) {
                return Ok::<_, Error>("No changes made".into());
            }
            api.patch(&name, &PatchParams::default(), &Patch::Merge(&diff))
                .await?;
            Ok::<_, Error>(format!("Patched {} {}", kind.kind, name))
        }
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::ActionDone {
            message: res,
            refresh_yaml: true,
        });
    });
}

pub fn spawn_utilization(
    state: Arc<AppState>,
    context: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = fetch_utilization(state, &context)
            .await
            .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::UtilizationLoaded {
            context,
            result: res,
        });
    });
}

async fn fetch_utilization(state: Arc<AppState>, context: &str) -> Result<ClusterUtilization> {
    let client = state.client(context).await?;
    let get_req = |path: &str| -> Result<http::Request<Vec<u8>>> {
        http::Request::builder()
            .method("GET")
            .uri(path)
            .body(Vec::new())
            .map_err(|e| Error::msg(e.to_string()))
    };

    let (node_metrics_res, pod_metrics_res, nodes_res, pods_res) = tokio::join!(
        client.request::<Value>(get_req("/apis/metrics.k8s.io/v1beta1/nodes")?),
        client.request::<Value>(get_req("/apis/metrics.k8s.io/v1beta1/pods")?),
        client.request::<Value>(get_req("/api/v1/nodes")?),
        client.request::<Value>(get_req("/api/v1/pods")?),
    );

    let metrics_available = node_metrics_res.is_ok() || pod_metrics_res.is_ok();
    let mut node_used: HashMap<String, (f64, f64)> = HashMap::new();
    if let Ok(nm) = node_metrics_res {
        for item in nm["items"].as_array().into_iter().flatten() {
            let name = item["metadata"]["name"].as_str().unwrap_or_default().to_string();
            let cpu = item["usage"]["cpu"].as_str().and_then(parse_cpu).unwrap_or(0.0);
            let mem = item["usage"]["memory"].as_str().and_then(parse_bytes).unwrap_or(0.0);
            node_used.insert(name, (cpu, mem));
        }
    }

    let mut pod_used: HashMap<(String, String), (f64, f64)> = HashMap::new();
    if let Ok(pm) = pod_metrics_res {
        for item in pm["items"].as_array().into_iter().flatten() {
            let ns = item["metadata"]["namespace"].as_str().unwrap_or_default().to_string();
            let name = item["metadata"]["name"].as_str().unwrap_or_default().to_string();
            let mut cpu = 0.0;
            let mut mem = 0.0;
            for c in item["containers"].as_array().into_iter().flatten() {
                cpu += c["usage"]["cpu"].as_str().and_then(parse_cpu).unwrap_or(0.0);
                mem += c["usage"]["memory"].as_str().and_then(parse_bytes).unwrap_or(0.0);
            }
            pod_used.insert((ns, name), (cpu, mem));
        }
    }

    let pods_val = pods_res?;
    let mut node_reqs: HashMap<String, (f64, f64, usize)> = HashMap::new();
    let mut pods = Vec::new();
    for p in pods_val["items"].as_array().into_iter().flatten() {
        let ns = p["metadata"]["namespace"].as_str().unwrap_or_default().to_string();
        let name = p["metadata"]["name"].as_str().unwrap_or_default().to_string();
        let phase = p["status"]["phase"].as_str().unwrap_or_default();
        let active = matches!(phase, "Running" | "Pending");
        let node = p["spec"]["nodeName"].as_str().map(ToString::to_string);

        let mut req_cpu = 0.0;
        let mut req_mem = 0.0;
        let mut lim_cpu: Option<f64> = Some(0.0);
        let mut lim_mem: Option<f64> = Some(0.0);
        for c in p["spec"]["containers"].as_array().into_iter().flatten() {
            req_cpu += c["resources"]["requests"]["cpu"]
                .as_str()
                .and_then(parse_cpu)
                .unwrap_or(0.0);
            req_mem += c["resources"]["requests"]["memory"]
                .as_str()
                .and_then(parse_bytes)
                .unwrap_or(0.0);
            match c["resources"]["limits"]["cpu"].as_str().and_then(parse_cpu) {
                Some(v) => {
                    if let Some(acc) = lim_cpu.as_mut() {
                        *acc += v;
                    }
                }
                None => lim_cpu = None,
            }
            match c["resources"]["limits"]["memory"].as_str().and_then(parse_bytes) {
                Some(v) => {
                    if let Some(acc) = lim_mem.as_mut() {
                        *acc += v;
                    }
                }
                None => lim_mem = None,
            }
        }

        if active {
            if let Some(n) = &node {
                let entry = node_reqs.entry(n.clone()).or_default();
                entry.0 += req_cpu;
                entry.1 += req_mem;
                entry.2 += 1;
            }
        }

        let used = pod_used.get(&(ns.clone(), name.clone()));
        pods.push(PodUsageEntry {
            namespace: ns,
            name,
            node,
            cpu_used: used.map(|u| u.0),
            cpu_req: req_cpu,
            cpu_lim: lim_cpu,
            mem_used: used.map(|u| u.1),
            mem_req: req_mem,
            mem_lim: lim_mem,
        });
    }

    let nodes_val = nodes_res?;
    let mut nodes = Vec::new();
    for n in nodes_val["items"].as_array().into_iter().flatten() {
        let name = n["metadata"]["name"].as_str().unwrap_or_default().to_string();
        let cpu_alloc = n["status"]["allocatable"]["cpu"]
            .as_str()
            .and_then(parse_cpu)
            .unwrap_or(0.0);
        let mem_alloc = n["status"]["allocatable"]["memory"]
            .as_str()
            .and_then(parse_bytes)
            .unwrap_or(0.0);
        let (cpu_req, mem_req, pod_count) = node_reqs.get(&name).copied().unwrap_or_default();
        let used = node_used.get(&name);
        nodes.push(NodeUsageEntry {
            name,
            cpu_used: used.map(|u| u.0),
            cpu_req,
            cpu_alloc,
            mem_used: used.map(|u| u.1),
            mem_req,
            mem_alloc,
            pods: pod_count,
        });
    }

    Ok(ClusterUtilization {
        metrics_available,
        nodes,
        pods,
    })
}

async fn resolve_service_port(api_pods: &Api<Pod>, svc: &Service, port: u16) -> Result<(String, u16)> {
    let spec = svc.spec.as_ref().ok_or_else(|| Error::msg("service has no spec"))?;
    let selector = spec
        .selector
        .as_ref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::msg("service has no selector"))?;
    let sel = selector
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",");
    let pods = api_pods.list(&ListParams::default().labels(&sel)).await?;
    let pod = pods
        .items
        .iter()
        .find(|p| {
            p.status
                .as_ref()
                .and_then(|s| s.conditions.as_ref())
                .is_some_and(|cs| cs.iter().any(|c| c.type_ == "Ready" && c.status == "True"))
        })
        .or(pods.items.first())
        .ok_or_else(|| Error::msg("no pods behind this service"))?;
    let svc_port = spec
        .ports
        .as_ref()
        .and_then(|ps| ps.iter().find(|p| p.port == port as i32))
        .ok_or_else(|| Error::msg(format!("service has no port {port}")))?;
    use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
    let target = match &svc_port.target_port {
        None => port,
        Some(IntOrString::Int(n)) => *n as u16,
        Some(IntOrString::String(named)) => pod
            .spec
            .as_ref()
            .and_then(|s| {
                s.containers
                    .iter()
                    .flat_map(|c| c.ports.iter().flatten())
                    .find(|p| p.name.as_deref() == Some(named.as_str()))
            })
            .map(|p| p.container_port as u16)
            .ok_or_else(|| Error::msg(format!("named port {named} not found")))?,
    };
    Ok((pod.metadata.name.clone().unwrap_or_default(), target))
}

#[allow(clippy::too_many_arguments)]
pub fn spawn_port_forward(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    kind: String,
    name: String,
    port: u16,
    local_port: Option<u16>,
    bind_addr: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = start_port_forward(
            state,
            context,
            namespace,
            kind,
            name,
            port,
            local_port,
            bind_addr,
        )
        .await
        .map_err(|e| e.to_string());
        let _ = tx.send(AppEvent::PortForwardStarted(res));
    });
}

#[allow(clippy::too_many_arguments)]
async fn start_port_forward(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    kind: String,
    name: String,
    port: u16,
    local_port: Option<u16>,
    bind_addr: String,
) -> Result<ForwardInfo> {
    let target = format!("{}/{}", kind.to_lowercase(), name);
    let running = state
        .streams
        .lock()
        .values()
        .filter_map(|h| h.forward.clone())
        .find(|f| {
            f.context == context
                && f.namespace == namespace
                && f.target == target
                && f.remote_port == port
                && local_port.is_none_or(|l| l == f.local_port)
        });
    if let Some(f) = running {
        return Ok(f);
    }

    let client = state.client(&context).await?;
    let pods: Api<Pod> = Api::namespaced(client.clone(), &namespace);
    let (pod, remote_port) = if kind == "Service" {
        let svc = Api::<Service>::namespaced(client.clone(), &namespace)
            .get(&name)
            .await?;
        resolve_service_port(&pods, &svc, port).await?
    } else {
        (name, port)
    };

    let addr: std::net::IpAddr = bind_addr
        .parse()
        .map_err(|_| Error::msg(format!("invalid bind address: {bind_addr}")))?;
    let listener = tokio::net::TcpListener::bind((addr, local_port.unwrap_or(0))).await?;
    let bound = listener.local_addr()?.port();
    let id = state.next_id();
    let info = ForwardInfo {
        id,
        context,
        namespace,
        target,
        remote_port: port,
        local_port: bound,
    };

    let state_drop = state.clone();
    let task = tokio::spawn(async move {
        while let Ok((mut conn, _)) = listener.accept().await {
            let pods = pods.clone();
            let pod = pod.clone();
            tokio::spawn(async move {
                let Ok(mut pf) = pods.portforward(&pod, &[remote_port]).await else {
                    return;
                };
                let Some(mut upstream) = pf.take_stream(remote_port) else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut conn, &mut upstream).await;
                drop(upstream);
                let _ = pf.join().await;
            });
        }
        state_drop.streams.lock().remove(&id);
    });

    state.streams.lock().insert(
        id,
        StreamHandle {
            abort: task.abort_handle(),
            stdin: None,
            resize: None,
            forward: Some(info.clone()),
        },
    );
    Ok(info)
}

pub fn list_port_forwards(state: &AppState) -> Vec<ForwardInfo> {
    let mut v: Vec<ForwardInfo> = state
        .streams
        .lock()
        .values()
        .filter_map(|h| h.forward.clone())
        .collect();
    v.sort_by_key(|f| f.id);
    v
}

pub fn stop_port_forward(state: &AppState, id: u64) -> Option<ForwardInfo> {
    if let Some(handle) = state.streams.lock().remove(&id) {
        handle.abort.abort();
        return handle.forward;
    }
    None
}

pub fn spawn_available_ports(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    kind: String,
    name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let client = state.client(&context).await?;
            let mut out = Vec::new();
            if kind == "Service" {
                let svc = Api::<Service>::namespaced(client, &namespace).get(&name).await?;
                if let Some(ports) = svc.spec.and_then(|s| s.ports) {
                    for p in ports {
                        if let Ok(port) = u16::try_from(p.port) {
                            let target = p.target_port.map(|tp| match tp {
                                k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::Int(n) => {
                                    format!("-> {n}")
                                }
                                k8s_openapi::apimachinery::pkg::util::intstr::IntOrString::String(s) => {
                                    format!("-> {s}")
                                }
                            });
                            out.push(AvailablePort {
                                port,
                                name: p.name,
                                protocol: p.protocol.unwrap_or_else(|| "TCP".into()),
                                detail: target,
                            });
                        }
                    }
                }
            } else {
                let pod = Api::<Pod>::namespaced(client, &namespace).get(&name).await?;
                if let Some(containers) = pod.spec.map(|s| s.containers) {
                    for c in containers {
                        for p in c.ports.into_iter().flatten() {
                            if let Ok(port) = u16::try_from(p.container_port) {
                                out.push(AvailablePort {
                                    port,
                                    name: p.name,
                                    protocol: p.protocol.unwrap_or_else(|| "TCP".into()),
                                    detail: Some(c.name.clone()),
                                });
                            }
                        }
                    }
                }
            }
            Ok::<_, Error>(out)
        }
        .await
        .map_err(|e| e.to_string());

        let _ = tx.send(AppEvent::PortsLoaded {
            context,
            namespace,
            kind,
            name,
            result: res,
        });
    });
}

/// Converts a Kubernetes LabelSelector into a label selector query string.
pub fn label_selector_string(sel: &LabelSelector) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(labels) = &sel.match_labels {
        for (k, v) in labels {
            parts.push(format!("{k}={v}"));
        }
    }
    if let Some(exprs) = &sel.match_expressions {
        for expr in exprs {
            let vals = expr.values.as_deref().unwrap_or(&[]);
            match expr.operator.as_str() {
                "In" if !vals.is_empty() => {
                    parts.push(format!("{} in ({})", expr.key, vals.join(",")));
                }
                "NotIn" if !vals.is_empty() => {
                    parts.push(format!("{} notin ({})", expr.key, vals.join(",")));
                }
                "Exists" => parts.push(expr.key.clone()),
                "DoesNotExist" => parts.push(format!("!{}", expr.key)),
                _ => {}
            }
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(","))
    }
}

async fn resolve_workload_selector(
    client: &Client,
    namespace: &str,
    kind: &str,
    name: &str,
) -> Result<String> {
    match kind {
        "Deployment" => {
            let dep = Api::<Deployment>::namespaced(client.clone(), namespace)
                .get(name)
                .await?;
            dep.spec
                .map(|s| s.selector)
                .as_ref()
                .and_then(label_selector_string)
                .ok_or_else(|| Error::msg(format!("{kind}/{name} has no pod selector")))
        }
        "StatefulSet" => {
            let sts = Api::<StatefulSet>::namespaced(client.clone(), namespace)
                .get(name)
                .await?;
            sts.spec
                .map(|s| s.selector)
                .as_ref()
                .and_then(label_selector_string)
                .ok_or_else(|| Error::msg(format!("{kind}/{name} has no pod selector")))
        }
        "DaemonSet" => {
            let ds = Api::<DaemonSet>::namespaced(client.clone(), namespace)
                .get(name)
                .await?;
            ds.spec
                .map(|s| s.selector)
                .as_ref()
                .and_then(label_selector_string)
                .ok_or_else(|| Error::msg(format!("{kind}/{name} has no pod selector")))
        }
        "Job" => {
            let job = Api::<Job>::namespaced(client.clone(), namespace)
                .get(name)
                .await?;
            let sel = job
                .spec
                .and_then(|s| s.selector)
                .as_ref()
                .and_then(label_selector_string)
                .unwrap_or_else(|| format!("batch.kubernetes.io/job-name={name}"));
            Ok(sel)
        }
        "CronJob" => {
            let cj = Api::<CronJob>::namespaced(client.clone(), namespace)
                .get(name)
                .await?;
            let cj_uid = cj.metadata.uid.as_deref();
            let jobs = Api::<Job>::namespaced(client.clone(), namespace)
                .list(&ListParams::default())
                .await?;
            let job_names: Vec<String> = jobs
                .items
                .into_iter()
                .filter(|j| {
                    j.metadata.owner_references.as_ref().is_some_and(|refs| {
                        refs.iter().any(|r| {
                            r.kind == "CronJob"
                                && (cj_uid.is_some_and(|u| u == r.uid) || r.name == name)
                        })
                    })
                })
                .filter_map(|j| j.metadata.name)
                .collect();
            if job_names.is_empty() {
                Ok(format!("batch.kubernetes.io/job-name=__none_{name}"))
            } else {
                Ok(format!("batch.kubernetes.io/job-name in ({})", job_names.join(",")))
            }
        }
        _ => Err(Error::msg(format!("unsupported workload kind {kind}"))),
    }
}

pub fn spawn_workload_pods(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    kind: String,
    name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let client = state.client(&context).await?;
            let selector = resolve_workload_selector(&client, &namespace, &kind, &name).await?;
            let pods = Api::<Pod>::namespaced(client, &namespace)
                .list(&ListParams::default().labels(&selector))
                .await?;
            let mut out: Vec<ControlledPodInfo> = pods
                .items
                .into_iter()
                .map(|p| {
                    let pod_name = p.metadata.name.clone().unwrap_or_default();
                    let phase = if p.metadata.deletion_timestamp.is_some() {
                        "Terminating".to_string()
                    } else {
                        p.status
                            .as_ref()
                            .and_then(|s| s.phase.clone())
                            .unwrap_or_else(|| "Unknown".to_string())
                    };
                    let total = p
                        .spec
                        .as_ref()
                        .map(|s| s.containers.len())
                        .unwrap_or(0);
                    let statuses = p
                        .status
                        .as_ref()
                        .and_then(|s| s.container_statuses.as_ref());
                    let ready_count = statuses
                        .map(|list| list.iter().filter(|c| c.ready).count())
                        .unwrap_or(0);
                    let restarts = statuses
                        .map(|list| list.iter().map(|c| c.restart_count).sum())
                        .unwrap_or(0);
                    let node = p
                        .spec
                        .as_ref()
                        .and_then(|s| s.node_name.clone())
                        .unwrap_or_default();
                    ControlledPodInfo {
                        name: pod_name,
                        phase,
                        ready: format!("{ready_count}/{total}"),
                        restarts,
                        node,
                    }
                })
                .collect();
            out.sort_by(|a, b| a.name.cmp(&b.name));
            Ok::<_, Error>(WorkloadPodsData { selector, pods: out })
        }
        .await
        .map_err(|e| e.to_string());

        let _ = tx.send(AppEvent::WorkloadPodsLoaded {
            context,
            namespace,
            kind,
            name,
            result: res,
        });
    });
}

fn format_fields_v1_key(raw: &str) -> String {
    if let Some(rest) = raw.strip_prefix("f:") {
        format!(".{rest}")
    } else if let Some(rest) = raw.strip_prefix("k:") {
        format!("[{rest}]")
    } else if let Some(rest) = raw.strip_prefix("v:") {
        format!("={rest}")
    } else if let Some(rest) = raw.strip_prefix("i:") {
        format!("[{rest}]")
    } else {
        raw.to_string()
    }
}

fn flatten_fields_v1(obj: &serde_json::Map<String, Value>, prefix: &str, out: &mut Vec<String>) {
    let mut keys: Vec<&String> = obj.keys().collect();
    keys.sort();
    for k in keys {
        let val = &obj[k];
        if k == "." {
            if !prefix.is_empty() {
                out.push(prefix.trim_start_matches('.').to_string());
            }
            continue;
        }
        let seg = format_fields_v1_key(k);
        let next = if prefix.is_empty() {
            seg
        } else {
            format!("{prefix}{seg}")
        };
        if let Some(child) = val.as_object() {
            if child.is_empty() {
                out.push(next.trim_start_matches('.').to_string());
            } else {
                flatten_fields_v1(child, &next, out);
            }
        } else {
            out.push(next.trim_start_matches('.').to_string());
        }
    }
}

pub fn format_duration_compact(secs: i64) -> String {
    let s = secs.max(0);
    if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m", s / 60)
    } else if s < 86400 {
        let h = s / 3600;
        let m = (s % 3600) / 60;
        if m == 0 {
            format!("{h}h")
        } else {
            format!("{h}h{m}m")
        }
    } else {
        let d = s / 86400;
        let h = (s % 86400) / 3600;
        if h == 0 {
            format!("{d}d")
        } else {
            format!("{d}d{h}h")
        }
    }
}

pub fn format_time_ago(rfc3339: &str) -> Option<String> {
    let dt = chrono::DateTime::parse_from_rfc3339(rfc3339).ok()?;
    let secs = (chrono::Utc::now() - dt.with_timezone(&chrono::Utc)).num_seconds();
    Some(format!("{} ago", format_duration_compact(secs)))
}

pub fn format_time_delta(newer_rfc3339: &str, older_rfc3339: &str) -> Option<String> {
    let newer = chrono::DateTime::parse_from_rfc3339(newer_rfc3339).ok()?;
    let older = chrono::DateTime::parse_from_rfc3339(older_rfc3339).ok()?;
    let secs = (newer.with_timezone(&chrono::Utc) - older.with_timezone(&chrono::Utc)).num_seconds();
    if secs < 0 {
        return None;
    }
    Some(format!("+{}", format_duration_compact(secs)))
}

/// Formats `metadata.managedFields` into a reverse-chronological field-ownership timeline.
pub fn format_managed_fields(obj: &Value) -> Vec<String> {
    let Some(entries) = obj["metadata"]["managedFields"].as_array() else {
        return vec!["(no managedFields present on this resource)".into()];
    };
    if entries.is_empty() {
        return vec!["(no managedFields present on this resource)".into()];
    }

    let mut sorted: Vec<&Value> = entries.iter().collect();
    sorted.sort_by(|a, b| {
        let ta = a["time"].as_str().unwrap_or("");
        let tb = b["time"].as_str().unwrap_or("");
        tb.cmp(ta)
    });

    let mut lines = Vec::new();
    for (idx, entry) in sorted.iter().enumerate() {
        let time = entry["time"].as_str().unwrap_or("-");
        let op = entry["operation"].as_str().unwrap_or("-");
        let manager = entry["manager"].as_str().unwrap_or("-");
        let sub = entry["subresource"].as_str();
        let prev_time = sorted.get(idx + 1).and_then(|p| p["time"].as_str());
        let time_info = match (format_time_ago(time), prev_time.and_then(|pt| format_time_delta(time, pt))) {
            (Some(ago), Some(delta)) => format!("{time} ({ago}, {delta})"),
            (Some(ago), None) => format!("{time} ({ago})"),
            _ => time.to_string(),
        };
        let header = match sub {
            Some(s) if !s.is_empty() => format!("{time_info}  {op:<6}  {manager}  [{s}]"),
            _ => format!("{time_info}  {op:<6}  {manager}"),
        };
        lines.push(header);
        if let Some(fv1) = entry["fieldsV1"].as_object() {
            let mut paths = Vec::new();
            flatten_fields_v1(fv1, "", &mut paths);
            if paths.is_empty() {
                lines.push("  (no field paths)".into());
            } else {
                for p in paths {
                    lines.push(format!("  {p}"));
                }
            }
        }
        lines.push(String::new());
    }
    lines
}

fn extract_images_from_value(v: &Value) -> String {
    let containers = v["spec"]["template"]["spec"]["containers"]
        .as_array()
        .or_else(|| v["template"]["spec"]["containers"].as_array())
        .or_else(|| v["spec"]["containers"].as_array());
    let Some(list) = containers else {
        return String::new();
    };
    list.iter()
        .filter_map(|c| c["image"].as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn spawn_revisions(
    state: Arc<AppState>,
    context: String,
    namespace: String,
    kind: String,
    name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let client = state.client(&context).await?;
            let mut out = Vec::new();
            match kind.as_str() {
                "Deployment" => {
                    let dep = Api::<Deployment>::namespaced(client.clone(), &namespace)
                        .get(&name)
                        .await?;
                    let dep_uid = dep.metadata.uid.as_deref();
                    let rss = Api::<ReplicaSet>::namespaced(client, &namespace)
                        .list(&ListParams::default())
                        .await?;
                    for rs in rss.items {
                        let owned = rs
                            .metadata
                            .owner_references
                            .as_ref()
                            .is_some_and(|refs| {
                                refs.iter().any(|r| {
                                    r.kind == "Deployment"
                                        && (dep_uid.is_some_and(|u| u == r.uid) || r.name == name)
                                })
                            });
                        if !owned {
                            continue;
                        }
                        let anns = rs.metadata.annotations.as_ref();
                        let rev = anns
                            .and_then(|a| a.get("deployment.kubernetes.io/revision"))
                            .and_then(|s| s.parse::<i64>().ok())
                            .unwrap_or(0);
                        let change_cause = anns
                            .and_then(|a| a.get("kubernetes.io/change-cause"))
                            .cloned();
                        let created = rs
                            .metadata
                            .creation_timestamp
                            .as_ref()
                            .map(|t| t.0.to_string())
                            .unwrap_or_default();
                        let template = rs.spec.and_then(|s| s.template);
                        let images = template
                            .as_ref()
                            .and_then(|t| t.spec.as_ref())
                            .map(|s| {
                                s.containers
                                    .iter()
                                    .filter_map(|c| c.image.as_deref())
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            })
                            .unwrap_or_default();
                        let yaml = match template {
                            Some(t) => serde_yaml::to_string(&t).unwrap_or_default(),
                            None => String::new(),
                        };
                        out.push(WorkloadRevision {
                            revision: rev,
                            name: rs.metadata.name.unwrap_or_default(),
                            created,
                            change_cause,
                            images,
                            yaml,
                        });
                    }
                }
                "StatefulSet" | "DaemonSet" => {
                    let uid = if kind == "StatefulSet" {
                        Api::<StatefulSet>::namespaced(client.clone(), &namespace)
                            .get(&name)
                            .await?
                            .metadata
                            .uid
                    } else {
                        Api::<DaemonSet>::namespaced(client.clone(), &namespace)
                            .get(&name)
                            .await?
                            .metadata
                            .uid
                    };
                    let crs = Api::<ControllerRevision>::namespaced(client, &namespace)
                        .list(&ListParams::default())
                        .await?;
                    for cr in crs.items {
                        let owned = cr
                            .metadata
                            .owner_references
                            .as_ref()
                            .is_some_and(|refs| {
                                refs.iter().any(|r| {
                                    r.kind == kind
                                        && (uid.as_deref().is_some_and(|u| u == r.uid) || r.name == name)
                                })
                            });
                        if !owned {
                            continue;
                        }
                        let change_cause = cr
                            .metadata
                            .annotations
                            .as_ref()
                            .and_then(|a| a.get("kubernetes.io/change-cause"))
                            .cloned();
                        let created = cr
                            .metadata
                            .creation_timestamp
                            .as_ref()
                            .map(|t| t.0.to_string())
                            .unwrap_or_default();
                        let data_val = cr
                            .data
                            .as_ref()
                            .map(|d| d.0.clone())
                            .unwrap_or(Value::Null);
                        let images = extract_images_from_value(&data_val);
                        let yaml = serde_yaml::to_string(&data_val).unwrap_or_default();
                        out.push(WorkloadRevision {
                            revision: cr.revision,
                            name: cr.metadata.name.unwrap_or_default(),
                            created,
                            change_cause,
                            images,
                            yaml,
                        });
                    }
                }
                _ => return Err(Error::msg(format!("Revision history is not supported for {kind}"))),
            }
            out.sort_by(|a, b| b.revision.cmp(&a.revision));
            Ok::<_, Error>(out)
        }
        .await
        .map_err(|e| e.to_string());

        let _ = tx.send(AppEvent::RevisionsLoaded {
            context,
            namespace,
            kind,
            name,
            result: res,
        });
    });
}

/// Extract ordered SSH candidate addresses from a Kubernetes Node object.
pub fn extract_node_addresses(node: &Node) -> Vec<NodeAddress> {
    let mut addrs: Vec<NodeAddress> = node
        .status
        .as_ref()
        .and_then(|s| s.addresses.as_ref())
        .map(|list| {
            list.iter()
                .filter_map(|a| {
                    let addr = a.address.trim();
                    if addr.is_empty() {
                        None
                    } else {
                        Some(NodeAddress {
                            kind: a.type_.clone(),
                            address: addr.to_string(),
                        })
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    let rank = |kind: &str| match kind {
        "InternalIP" => 0,
        "ExternalIP" => 1,
        "Hostname" => 2,
        _ => 3,
    };
    addrs.sort_by_key(|a| rank(&a.kind));

    let mut deduped: Vec<NodeAddress> = Vec::with_capacity(addrs.len());
    for a in addrs {
        if !deduped.iter().any(|d| d.address == a.address) {
            deduped.push(a);
        }
    }
    deduped
}

pub fn spawn_node_addresses(
    state: Arc<AppState>,
    context: String,
    node_name: String,
    tx: UnboundedSender<AppEvent>,
) {
    tokio::spawn(async move {
        let res = async {
            let client = state.client(&context).await?;
            let api: Api<Node> = Api::all(client);
            let node = api.get(&node_name).await?;
            Ok::<_, Error>(extract_node_addresses(&node))
        }
        .await
        .map_err(|e| e.to_string());

        let _ = tx.send(AppEvent::NodeAddressesLoaded {
            context,
            node: node_name,
            result: res,
        });
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelectorRequirement;
    use std::collections::BTreeMap;

    #[test]
    fn label_selector_formats_match_labels_and_expressions() {
        let mut labels = BTreeMap::new();
        labels.insert("app".into(), "web".into());
        labels.insert("tier".into(), "frontend".into());
        let sel = LabelSelector {
            match_labels: Some(labels),
            match_expressions: Some(vec![
                LabelSelectorRequirement {
                    key: "env".into(),
                    operator: "In".into(),
                    values: Some(vec!["prod".into(), "staging".into()]),
                },
                LabelSelectorRequirement {
                    key: "canary".into(),
                    operator: "DoesNotExist".into(),
                    values: None,
                },
            ]),
        };
        assert_eq!(
            label_selector_string(&sel).as_deref(),
            Some("app=web,tier=frontend,env in (prod,staging),!canary")
        );
        assert_eq!(label_selector_string(&LabelSelector::default()), None);
    }

    #[test]
    fn format_managed_fields_sorts_newest_first_and_flattens_paths() {
        let obj = json!({
            "metadata": {
                "managedFields": [
                    {
                        "manager": "kubectl-apply",
                        "operation": "Apply",
                        "time": "2026-12-01T10:00:00Z",
                        "fieldsV1": {
                            "f:spec": {
                                "f:replicas": {}
                            }
                        }
                    },
                    {
                        "manager": "argocd",
                        "operation": "Update",
                        "time": "2026-12-02T12:00:00Z",
                        "fieldsV1": {
                            "f:spec": {
                                "f:template": {
                                    "f:spec": {
                                        "f:containers": {
                                            "k:{\"name\":\"web\"}": {
                                                "f:image": {}
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                ]
            }
        });
        let lines = format_managed_fields(&obj);
        assert!(lines[0].contains("2026-12-02T12:00:00Z") && lines[0].contains("argocd"));
        assert!(lines[0].contains("+1d2h"));
        assert!(lines.iter().any(|l| l.contains("spec.template.spec.containers[{\"name\":\"web\"}].image")));
        assert!(lines.iter().any(|l| l.contains("2026-12-01T10:00:00Z") && l.contains("kubectl-apply")));
        assert!(lines.iter().any(|l| l.trim() == "spec.replicas"));
    }

    #[test]
    fn extract_pod_containers_separates_running_from_terminated() {
        let pod: Pod = serde_json::from_value(json!({
            "spec": {
                "initContainers": [{"name": "init-db"}, {"name": "sidecar-init"}],
                "containers": [{"name": "app"}, {"name": "helper"}],
                "ephemeralContainers": [{"name": "dbg"}]
            },
            "status": {
                "initContainerStatuses": [
                    {"name": "init-db", "state": {"terminated": {"exitCode": 0}}},
                    {"name": "sidecar-init", "state": {"running": {}}}
                ],
                "containerStatuses": [
                    {"name": "app", "state": {"running": {}}},
                    {"name": "helper", "state": {"waiting": {"reason": "CrashLoopBackOff"}}}
                ],
                "ephemeralContainerStatuses": [
                    {"name": "dbg", "state": {"terminated": {"exitCode": 0}}}
                ]
            }
        }))
        .unwrap();
        let (all, running) = extract_pod_containers(&pod);
        assert_eq!(all, vec!["app", "helper", "init-db", "sidecar-init", "dbg"]);
        assert_eq!(running, vec!["app", "sidecar-init"]);
    }

    #[test]
    fn json_merge_patch_computes_minimal_diff() {
        let orig = json!({
            "metadata": {"name": "web", "labels": {"a": "1", "b": "2"}},
            "spec": {"replicas": 1, "unchanged": true},
            "status": {"readyReplicas": 1}
        });
        let updated = json!({
            "metadata": {"name": "web", "labels": {"a": "1", "c": "3"}},
            "spec": {"replicas": 3, "unchanged": true},
            "status": {"readyReplicas": 1}
        });
        assert_eq!(
            json_merge_patch(&orig, &updated),
            json!({
                "metadata": {"labels": {"b": null, "c": "3"}},
                "spec": {"replicas": 3}
            })
        );
    }

    #[test]
    fn extract_pod_resize_patch_detects_resources_only_change() {
        let orig = json!({
            "metadata": {"name": "web", "namespace": "default"},
            "spec": {
                "nodeName": "node-1",
                "containers": [
                    {"name": "app", "image": "nginx", "resources": {"requests": {"cpu": "100m"}}},
                    {"name": "sidecar", "image": "envoy"}
                ]
            }
        });
        let resized = json!({
            "metadata": {"name": "web", "namespace": "default"},
            "spec": {
                "nodeName": "node-1",
                "containers": [
                    {"name": "app", "image": "nginx", "resources": {"requests": {"cpu": "250m"}, "limits": {"memory": "512Mi"}}},
                    {"name": "sidecar", "image": "envoy"}
                ]
            }
        });
        assert_eq!(
            extract_pod_resize_patch(&orig, &resized),
            Some(json!({
                "spec": {
                    "containers": [
                        {"name": "app", "resources": {"requests": {"cpu": "250m"}, "limits": {"memory": "512Mi"}}}
                    ]
                }
            }))
        );

        let also_label = json!({
            "metadata": {"name": "web", "namespace": "default", "labels": {"env": "prod"}},
            "spec": resized["spec"].clone()
        });
        assert_eq!(extract_pod_resize_patch(&orig, &also_label), None);
    }

    #[test]
    fn build_resize_patch_formats_requests_and_limits() {
        let c = PodResizeContainer {
            name: "app".into(),
            is_init: false,
            cpu_req: "200m".into(),
            mem_req: "256Mi".into(),
            cpu_lim: "1".into(),
            mem_lim: "".into(),
        };
        assert_eq!(
            build_resize_patch(&c),
            json!({
                "spec": {
                    "containers": [{
                        "name": "app",
                        "resources": {
                            "requests": {"cpu": "200m", "memory": "256Mi"},
                            "limits": {"cpu": "1"}
                        }
                    }]
                }
            })
        );
    }

    #[test]
    fn format_events_lines_sorts_newest_first() {
        let e1: Event = serde_json::from_value(json!({
            "type": "Normal",
            "reason": "Scheduled",
            "message": "Assigned pod",
            "lastTimestamp": "2026-12-02T10:00:00Z"
        }))
        .unwrap();
        let e2: Event = serde_json::from_value(json!({
            "type": "Warning",
            "reason": "BackOff",
            "count": 4,
            "message": "Back-off restarting failed container",
            "source": {"component": "kubelet"},
            "lastTimestamp": "2026-12-02T12:00:00Z"
        }))
        .unwrap();
        let lines = format_events_lines(vec![e1, e2], false);
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("Warning") && lines[0].contains("BackOff (x4)") && lines[0].contains("[kubelet]"));
        assert!(lines[1].contains("Normal") && lines[1].contains("Scheduled"));
    }

    #[test]
    fn build_job_from_cronjob_sets_template_and_owner() {
        let cj: CronJob = serde_json::from_value(json!({
            "metadata": {"name": "nightly", "namespace": "ops", "uid": "uid-123"},
            "spec": {
                "schedule": "0 0 * * *",
                "jobTemplate": {
                    "metadata": {"labels": {"app": "nightly"}},
                    "spec": {
                        "template": {
                            "spec": {
                                "restartPolicy": "Never",
                                "containers": [{"name": "job", "image": "busybox"}]
                            }
                        }
                    }
                }
            }
        }))
        .unwrap();
        let job = build_job_from_cronjob(&cj, "nightly", "ops");
        assert_eq!(job.metadata.generate_name.as_deref(), Some("nightly-manual-"));
        assert_eq!(job.metadata.namespace.as_deref(), Some("ops"));
        assert_eq!(
            job.metadata.annotations.as_ref().and_then(|a| a.get("cronjob.kubernetes.io/instantiate")).map(String::as_str),
            Some("manual")
        );
        assert_eq!(
            job.metadata.owner_references.as_ref().and_then(|o| o.first()).map(|o| o.uid.as_str()),
            Some("uid-123")
        );
        assert!(job.spec.is_some());
    }

    #[test]
    fn is_restartable_and_restart_patch_cover_all_supported_kinds() {
        let mk = |group: &str, kind: &str| KindRef {
            group: group.into(),
            version: "v1".into(),
            kind: kind.into(),
            plural: String::new(),
            namespaced: true,
            verbs: vec![],
        };
        for (g, k) in [
            ("apps", "Deployment"),
            ("apps", "StatefulSet"),
            ("apps", "DaemonSet"),
            ("extensions", "Deployment"),
            ("argoproj.io", "Rollout"),
            ("apps.openshift.io", "DeploymentConfig"),
            ("apps.kruise.io", "CloneSet"),
            ("apps.kruise.io", "StatefulSet"),
            ("apps.kruise.io", "DaemonSet"),
            ("serving.knative.dev", "Service"),
        ] {
            assert!(is_restartable(&mk(g, k)), "{g}/{k} should be restartable");
        }
        for (g, k) in [
            ("", "Pod"),
            ("", "Service"),
            ("apps", "ReplicaSet"),
            ("batch", "Job"),
            ("batch", "CronJob"),
        ] {
            assert!(!is_restartable(&mk(g, k)), "{g}/{k} should not be restartable");
        }

        let rollout_patch = restart_patch(&mk("argoproj.io", "Rollout"), "2026-12-03T12:00:00Z");
        assert_eq!(rollout_patch["spec"]["restartAt"], "2026-12-03T12:00:00Z");

        let deploy_patch = restart_patch(&mk("apps", "Deployment"), "2026-12-03T12:00:00Z");
        assert_eq!(
            deploy_patch["spec"]["template"]["metadata"]["annotations"]["kubectl.kubernetes.io/restartedAt"],
            "2026-12-03T12:00:00Z"
        );
    }

    #[test]
    fn extract_node_addresses_orders_and_dedups() {
        use k8s_openapi::api::core::v1::{NodeAddress as K8sNodeAddress, NodeStatus};
        let node = Node {
            status: Some(NodeStatus {
                addresses: Some(vec![
                    K8sNodeAddress {
                        type_: "Hostname".into(),
                        address: "worker-1".into(),
                    },
                    K8sNodeAddress {
                        type_: "ExternalIP".into(),
                        address: "203.0.113.10".into(),
                    },
                    K8sNodeAddress {
                        type_: "InternalIP".into(),
                        address: "10.0.0.2".into(),
                    },
                    K8sNodeAddress {
                        type_: "InternalDNS".into(),
                        address: "10.0.0.2".into(),
                    },
                    K8sNodeAddress {
                        type_: "ExternalDNS".into(),
                        address: "  ".into(),
                    },
                ]),
                ..Default::default()
            }),
            ..Default::default()
        };

        let got = extract_node_addresses(&node);
        assert_eq!(
            got,
            vec![
                NodeAddress {
                    kind: "InternalIP".into(),
                    address: "10.0.0.2".into(),
                },
                NodeAddress {
                    kind: "ExternalIP".into(),
                    address: "203.0.113.10".into(),
                },
                NodeAddress {
                    kind: "Hostname".into(),
                    address: "worker-1".into(),
                },
            ]
        );
    }
}
