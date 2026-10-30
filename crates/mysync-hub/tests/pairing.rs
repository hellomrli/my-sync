use chrono::{Duration, Utc};
use mysync_core::{sync::EndpointLocation, sync::SyncMode, Secret};
use mysync_hub::{
    agent::{self, Agent, AgentConfig},
    model::*,
    server::Hub,
};
use mysync_index::Db;
use mysync_runtime::{CreateSyncInput, Runtime};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

struct TestHub {
    url: String,
    admin: String,
    db: Arc<Db>,
    client: reqwest::Client,
    handle: tokio::task::JoinHandle<()>,
}

impl TestHub {
    async fn start(db: Arc<Db>) -> Self {
        let admin = mysync_hub::random_token();
        let hub = Hub::new(db.clone(), &admin).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            axum::serve(listener, hub.router()).await.unwrap();
        });
        Self {
            url,
            admin,
            db,
            client: reqwest::Client::new(),
            handle,
        }
    }

    async fn memory() -> Self {
        Self::start(Arc::new(Db::open_memory().unwrap())).await
    }

    async fn request(&self, path: &str, token: &str, data: Option<Value>) -> reqwest::Response {
        let url = format!("{}{path}", self.url);
        let request = match data {
            Some(data) => self.client.post(url).json(&data),
            None => self.client.get(url),
        };
        request.bearer_auth(token).send().await.unwrap()
    }

    async fn admin_post(&self, path: &str, data: Value) -> Value {
        self.request(path, &self.admin, Some(data))
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn register(&self, id: &str) -> String {
        self.admin_post("/api/devices", json!({"id": id, "name": "paired node"}))
            .await["token"]
            .as_str()
            .unwrap()
            .into()
    }

    fn device(&self, id: &str) -> Device {
        self.db.get_document("hub_device", id).unwrap().unwrap()
    }

    fn command(&self, id: &str) -> Command {
        self.db.get_document("hub_command", id).unwrap().unwrap()
    }

    fn seed_command(
        &self,
        device: &str,
        task: &str,
        status: CommandStatus,
        action: Action,
    ) -> Command {
        let request = CreateCommand {
            id: ulid::Ulid::new().to_string(),
            task_id: task.into(),
            action,
            dry_run: false,
        };
        let result =
            (!matches!(status, CommandStatus::Queued | CommandStatus::Delivered)).then(|| {
                CommandResult {
                    id: request.id.clone(),
                    status,
                    code: match status {
                        CommandStatus::Running => "running",
                        CommandStatus::Succeeded => "completed",
                        CommandStatus::Cancelled => "cancelled",
                        CommandStatus::Rejected => "task_not_allowed",
                        _ => "failed",
                    }
                    .into(),
                    changed_files: 7,
                    conflicts: 2,
                }
            });
        let command = Command {
            device_id: device.into(),
            request,
            issued_at: Utc::now(),
            status,
            result,
        };
        self.db
            .put_document("hub_command", &command.request.id, &command)
            .unwrap();
        command
    }
}

impl Drop for TestHub {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn local_task() -> (tempfile::TempDir, Runtime, String) {
    let temp = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(Some(temp.path().join("state"))).unwrap();
    for dir in ["left", "right"] {
        std::fs::create_dir(temp.path().join(dir)).unwrap();
    }
    std::fs::write(temp.path().join("left/document.txt"), "local contents").unwrap();
    let task = runtime
        .create_sync_task(CreateSyncInput {
            name: "local task".into(),
            dataset_id: None,
            left: EndpointLocation::Local {
                root: temp.path().join("left"),
            },
            right: EndpointLocation::Local {
                root: temp.path().join("right"),
            },
            mode: SyncMode::Copy,
            schedule: "manual".into(),
            exclusive_access: false,
        })
        .unwrap();
    (temp, runtime, task.id)
}

fn config(runtime: &Runtime, hub: &TestHub, tasks: Vec<String>) -> AgentConfig {
    AgentConfig {
        url: hub.url.clone(),
        device_id: runtime.db.device_id().unwrap(),
        allowed_tasks: tasks,
        allow_insecure_http: false,
    }
}

fn pairing(runtime: &Runtime) -> Option<Value> {
    runtime
        .db
        .get_document("hub_agent_pairing", "self")
        .unwrap()
}

fn outbox(runtime: &Runtime, url: &str) -> String {
    let key = pairing(runtime).map_or_else(
        || mysync_core::hash::blake3_hex(url.as_bytes()),
        |value| value["id"].as_str().unwrap().into(),
    );
    format!("agent_outbox:{key}")
}

#[tokio::test]
async fn rotation_is_admin_only_strict_and_invalidates_old_authentication() {
    let hub = TestHub::memory().await;
    let device = ulid::Ulid::new().to_string();
    let token = hub.register(&device).await;
    let route = format!("/api/devices/{device}/rotate-token");
    for unauthorized in [
        "",
        token.as_str(),
        "an-invalid-admin-token-with-enough-characters",
    ] {
        assert_eq!(
            hub.request(&route, unauthorized, Some(json!({})))
                .await
                .status(),
            401
        );
    }
    assert_eq!(
        hub.request(&route, &hub.admin, Some(json!({"token": "chosen"})))
            .await
            .status(),
        422
    );
    assert_eq!(
        hub.request(&route, &hub.admin, Some(json!({"reactivate": "true"})))
            .await
            .status(),
        422
    );
    assert_eq!(
        hub.device(&device).token_hash,
        mysync_hub::token_hash(&token)
    );
    assert_eq!(
        hub.request(
            "/api/devices/not-an-id/rotate-token",
            &hub.admin,
            Some(json!({}))
        )
        .await
        .status(),
        400
    );
    assert_eq!(
        hub.request(
            &format!("/api/devices/{}/rotate-token", ulid::Ulid::new()),
            &hub.admin,
            Some(json!({}))
        )
        .await
        .status(),
        404
    );

    let response = hub.request(&route, &hub.admin, Some(json!({}))).await;
    assert_eq!(response.headers()["cache-control"], "no-store");
    let rotated: Value = response.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(rotated["id"], device);
    let next = rotated["token"].as_str().unwrap();
    assert_ne!(next, token);
    assert_eq!(next.len(), 43);
    assert_eq!(hub.device(&device).token_hash, mysync_hub::token_hash(next));
    for operation in ["poll", "result"] {
        let data = if operation == "poll" {
            json!({"version": 1, "tasks": []})
        } else {
            json!({"id": ulid::Ulid::new().to_string(), "status": "running", "code": "running", "changed_files": 0, "conflicts": 0})
        };
        assert_eq!(
            hub.request(
                &format!("/agent/v1/devices/{device}/{operation}"),
                &token,
                Some(data)
            )
            .await
            .status(),
            401
        );
    }
    hub.request(
        &format!("/agent/v1/devices/{device}/poll"),
        next,
        Some(json!({"version": 1, "tasks": []})),
    )
    .await
    .error_for_status()
    .unwrap();
    let public: Value = hub
        .request("/api/devices", &hub.admin, None)
        .await
        .json()
        .await
        .unwrap();
    assert!(public[0].get("token").is_none());
    assert!(public[0].get("token_hash").is_none());
    assert!(!public.to_string().contains(next));
    assert!(!public.to_string().contains(&token));
}

#[tokio::test]
async fn revoked_devices_require_explicit_reenrollment_and_keep_their_identity() {
    let hub = TestHub::memory().await;
    let device = ulid::Ulid::new().to_string();
    let token = hub.register(&device).await;
    hub.admin_post(&format!("/api/devices/{device}/revoke"), json!({}))
        .await;
    let route = format!("/api/devices/{device}/rotate-token");
    assert_eq!(
        hub.request(&route, &hub.admin, Some(json!({})))
            .await
            .status(),
        403
    );
    assert!(hub.device(&device).revoked);
    // Older hubs could leave a queue behind when revoking a device.
    let stale = hub.seed_command(
        &device,
        &ulid::Ulid::new().to_string(),
        CommandStatus::Queued,
        Action::Run,
    );
    let rotated = hub.admin_post(&route, json!({"reactivate": true})).await;
    let restored = hub.device(&device);
    assert_eq!(restored.id, device);
    assert_eq!(restored.name, "paired node");
    assert!(!restored.revoked);
    assert!(restored.last_seen.is_none());
    assert!(restored.tasks.is_empty());
    assert_eq!(
        hub.command(&stale.request.id).status,
        CommandStatus::Rejected
    );
    assert_eq!(
        hub.request(
            &format!("/agent/v1/devices/{device}/poll"),
            &token,
            Some(json!({"version": 1, "tasks": []}))
        )
        .await
        .status(),
        401
    );
    let poll: PollResponse = hub
        .request(
            &format!("/agent/v1/devices/{device}/poll"),
            rotated["token"].as_str().unwrap(),
            Some(json!({"version": 1, "tasks": []})),
        )
        .await
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(poll.commands.is_empty());
    assert_eq!(
        hub.db.list_documents::<Device>("hub_device").unwrap().len(),
        1
    );
}

#[tokio::test]
async fn access_changes_retire_pending_work_without_rewriting_terminal_or_other_device_history() {
    for action in ["revoke", "rotate-token"] {
        let hub = TestHub::memory().await;
        let device = ulid::Ulid::new().to_string();
        let other = ulid::Ulid::new().to_string();
        let task = ulid::Ulid::new().to_string();
        let token = hub.register(&device).await;
        hub.register(&other).await;
        hub.request(
            &format!("/agent/v1/devices/{device}/poll"),
            &token,
            Some(json!({"version": 1, "tasks": [{"id": task, "name": "task", "kind": "sync"}]})),
        )
        .await
        .error_for_status()
        .unwrap();
        let mut commands = Vec::new();
        for id in [&device, &other] {
            for status in [
                CommandStatus::Queued,
                CommandStatus::Delivered,
                CommandStatus::Running,
                CommandStatus::Succeeded,
                CommandStatus::Failed,
                CommandStatus::Cancelled,
                CommandStatus::Rejected,
            ] {
                for kind in [Action::Run, Action::Cancel] {
                    commands.push(hub.seed_command(id, &task, status, kind));
                }
            }
        }
        let changed = hub
            .admin_post(&format!("/api/devices/{device}/{action}"), json!({}))
            .await;
        for previous in &commands {
            let next = hub.command(&previous.request.id);
            if previous.device_id != device || previous.status.terminal() {
                assert_eq!(
                    serde_json::to_value(&next).unwrap(),
                    serde_json::to_value(previous).unwrap()
                );
            } else {
                assert_eq!(
                    next.status,
                    if previous.status == CommandStatus::Queued {
                        CommandStatus::Rejected
                    } else {
                        CommandStatus::Failed
                    }
                );
                assert_eq!(
                    next.result.as_ref().unwrap().code,
                    if action == "revoke" {
                        "device_revoked"
                    } else {
                        "credentials_rotated"
                    }
                );
                assert_eq!(next.issued_at, previous.issued_at);
                assert_eq!(next.request, previous.request);
            }
        }
        assert!(hub.device(&device).tasks.is_empty());
        if action == "rotate-token" {
            let queued = &commands[0].request;
            let path = format!("/api/devices/{device}/commands");
            let replay = hub
                .admin_post(&path, serde_json::to_value(queued).unwrap())
                .await;
            assert_eq!(replay["status"], "rejected");
            let fresh = CreateCommand {
                id: ulid::Ulid::new().to_string(),
                ..queued.clone()
            };
            assert_eq!(
                hub.request(
                    &path,
                    &hub.admin,
                    Some(serde_json::to_value(&fresh).unwrap())
                )
                .await
                .status(),
                403
            );
            let poll: PollResponse = hub.request(&format!("/agent/v1/devices/{device}/poll"), changed["token"].as_str().unwrap(), Some(json!({"version": 1, "tasks": [{"id": task, "name": "task", "kind": "sync"}]})))
                .await.error_for_status().unwrap().json().await.unwrap();
            assert!(poll.commands.is_empty());
            hub.admin_post(&path, serde_json::to_value(fresh).unwrap())
                .await;
        }
    }
}

#[tokio::test]
async fn access_change_storage_failure_keeps_both_old_credentials_and_queue() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hub.db");
    let hub = TestHub::start(Arc::new(Db::open(&path).unwrap())).await;
    let device = ulid::Ulid::new().to_string();
    let token = hub.register(&device).await;
    let queued = hub.seed_command(
        &device,
        &ulid::Ulid::new().to_string(),
        CommandStatus::Queued,
        Action::Run,
    );
    let previous = serde_json::to_value(hub.device(&device)).unwrap();
    let connection = rusqlite::Connection::open(path).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER fail_reset BEFORE INSERT ON documents WHEN NEW.kind='hub_command'
        BEGIN SELECT RAISE(ABORT, 'injected command failure'); END;",
        )
        .unwrap();
    for action in ["rotate-token", "revoke"] {
        assert_eq!(
            hub.request(
                &format!("/api/devices/{device}/{action}"),
                &hub.admin,
                Some(json!({}))
            )
            .await
            .status(),
            500
        );
        assert_eq!(serde_json::to_value(hub.device(&device)).unwrap(), previous);
        assert_eq!(
            serde_json::to_value(hub.command(&queued.request.id)).unwrap(),
            serde_json::to_value(&queued).unwrap()
        );
    }
    assert_eq!(
        hub.device(&device).token_hash,
        mysync_hub::token_hash(&token)
    );
}

#[tokio::test]
async fn rotated_authentication_and_retired_commands_survive_hub_restart() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hub.db");
    let hub = TestHub::start(Arc::new(Db::open(&path).unwrap())).await;
    let device = ulid::Ulid::new().to_string();
    let old_token = hub.register(&device).await;
    let command = hub.seed_command(
        &device,
        &ulid::Ulid::new().to_string(),
        CommandStatus::Delivered,
        Action::Run,
    );
    let rotated = hub
        .admin_post(&format!("/api/devices/{device}/rotate-token"), json!({}))
        .await;
    hub.handle.abort();
    while !hub.handle.is_finished() {
        tokio::task::yield_now().await;
    }
    drop(hub);

    let reopened = TestHub::start(Arc::new(Db::open(&path).unwrap())).await;
    let poll_path = format!("/agent/v1/devices/{device}/poll");
    assert_eq!(
        reopened
            .request(
                &poll_path,
                &old_token,
                Some(json!({"version": 1, "tasks": []}))
            )
            .await
            .status(),
        401
    );
    let poll: PollResponse = reopened
        .request(
            &poll_path,
            rotated["token"].as_str().unwrap(),
            Some(json!({"version": 1, "tasks": []})),
        )
        .await
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(poll.commands.is_empty());
    let retired = reopened.command(&command.request.id);
    assert_eq!(retired.status, CommandStatus::Failed);
    assert_eq!(retired.result.unwrap().code, "credentials_rotated");
}

#[tokio::test]
async fn failed_repair_preserves_previous_pairing_and_never_publishes_new_secret() {
    let (_temp, runtime, task) = local_task();
    let previous = TestHub::memory().await;
    let next = TestHub::memory().await;
    let device = runtime.db.device_id().unwrap();
    let old_token = previous.register(&device).await;
    let new_token = next.register(&device).await;
    let old_config = config(&runtime, &previous, vec![task.clone()]);
    agent::configure(&runtime, old_config.clone(), &old_token).unwrap();
    let old_pairing = pairing(&runtime).unwrap();
    let secrets_before = std::fs::read(runtime.paths.secrets_path()).unwrap();
    let connection = rusqlite::Connection::open(runtime.paths.db_path()).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER fail_pair BEFORE INSERT ON documents WHEN NEW.kind='hub_agent_pairing'
        BEGIN SELECT RAISE(ABORT, 'injected pairing failure'); END;",
        )
        .unwrap();
    let new_config = config(&runtime, &next, vec![task]);
    assert!(agent::configure(&runtime, new_config.clone(), &new_token).is_err());
    assert_eq!(pairing(&runtime).unwrap(), old_pairing);
    assert_eq!(
        runtime
            .db
            .get_document::<Value>("hub_agent_config", "self")
            .unwrap()
            .unwrap(),
        serde_json::to_value(old_config).unwrap()
    );
    let secrets_after = std::fs::read(runtime.paths.secrets_path()).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&secrets_after).unwrap(),
        serde_json::from_slice::<Value>(&secrets_before).unwrap()
    );
    let mut agent = Agent::load(runtime.clone(), CancellationToken::new())
        .unwrap()
        .unwrap();
    agent.step().await.unwrap();
    assert!(previous.device(&device).last_seen.is_some());
    assert!(next.device(&device).last_seen.is_none());
    drop(agent);

    connection.execute_batch("DROP TRIGGER fail_pair").unwrap();
    agent::configure(&runtime, new_config, &new_token).unwrap();
    assert_ne!(pairing(&runtime).unwrap(), old_pairing);
    assert!(runtime
        .service_secret(&format!(
            "hub-agent:{}",
            old_pairing["id"].as_str().unwrap()
        ))
        .unwrap()
        .is_none());
    let mut agent = Agent::load(runtime.clone(), CancellationToken::new())
        .unwrap()
        .unwrap();
    agent.step().await.unwrap();
    assert!(next.device(&device).last_seen.is_some());
    for kind in ["hub_agent_config", "hub_agent_pairing"] {
        let public = runtime
            .db
            .get_document::<Value>(kind, "self")
            .unwrap()
            .unwrap()
            .to_string();
        assert!(!public.contains(&new_token));
        assert!(!public.contains(&old_token));
    }
}

#[tokio::test]
async fn fresh_pairing_quarantines_old_results_and_cancellation_cutoffs() {
    let (temp, runtime, task) = local_task();
    let hub = TestHub::memory().await;
    let device = runtime.db.device_id().unwrap();
    let token = hub.register(&device).await;
    let settings = config(&runtime, &hub, vec![task.clone()]);
    agent::configure(&runtime, settings.clone(), &token).unwrap();
    let old_outbox = outbox(&runtime, &hub.url);
    let mut agent = Agent::load(runtime.clone(), CancellationToken::new())
        .unwrap()
        .unwrap();
    agent.step().await.unwrap();
    assert!(agent::configure(&runtime, settings.clone(), &token).is_err());
    assert!(Agent::load(runtime.clone(), CancellationToken::new()).is_err());
    drop(agent);
    let stale = hub.seed_command(&device, &task, CommandStatus::Running, Action::Run);
    let result = CommandResult {
        id: stale.request.id.clone(),
        status: CommandStatus::Succeeded,
        code: "completed".into(),
        changed_files: 1,
        conflicts: 0,
    };
    runtime
        .db
        .put_document(&old_outbox, &result.id, &result)
        .unwrap();
    runtime
        .db
        .put_document(
            &format!("{old_outbox}_cancel_before"),
            &task,
            &(Utc::now() + Duration::days(1)),
        )
        .unwrap();
    let rotated = hub
        .admin_post(&format!("/api/devices/{device}/rotate-token"), json!({}))
        .await;
    let next_token = rotated["token"].as_str().unwrap();
    assert_eq!(
        hub.request(
            &format!("/agent/v1/devices/{device}/result"),
            next_token,
            Some(serde_json::to_value(&result).unwrap())
        )
        .await
        .status(),
        409
    );
    agent::configure(&runtime, settings, next_token).unwrap();
    assert_ne!(outbox(&runtime, &hub.url), old_outbox);
    let mut agent = Agent::load(runtime.clone(), CancellationToken::new())
        .unwrap()
        .unwrap();
    agent.step().await.unwrap();
    let command: Command = serde_json::from_value(
        hub.admin_post(
            &format!("/api/devices/{device}/commands"),
            json!({"id": ulid::Ulid::new().to_string(), "task_id": task, "action": "run"}),
        )
        .await,
    )
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            agent.step().await.unwrap();
            if hub.command(&command.request.id).status.terminal() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        hub.command(&command.request.id).status,
        CommandStatus::Succeeded
    );
    assert_eq!(
        std::fs::read_to_string(temp.path().join("right/document.txt")).unwrap(),
        "local contents"
    );
    assert_eq!(
        hub.command(&stale.request.id).result.unwrap().code,
        "credentials_rotated"
    );
    assert_eq!(
        runtime
            .db
            .get_document::<CommandResult>(&old_outbox, &result.id)
            .unwrap()
            .unwrap(),
        result
    );
    assert!(runtime
        .db
        .get_run::<Value>(&stale.request.id)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn allowlist_edits_and_legacy_pairings_keep_retrying_the_same_outbox() {
    for legacy in [false, true] {
        let (_temp, runtime, task) = local_task();
        let hub = TestHub::memory().await;
        let device = runtime.db.device_id().unwrap();
        let token = hub.register(&device).await;
        let mut settings = config(&runtime, &hub, vec![task.clone()]);
        if legacy {
            let mut secret = Secret::new();
            secret.set("token", &token);
            runtime.set_service_secret("hub-agent", &secret).unwrap();
            runtime
                .db
                .put_document("hub_agent_config", "self", &settings)
                .unwrap();
        } else {
            agent::configure(&runtime, settings.clone(), &token).unwrap();
        }
        let previous_pairing = pairing(&runtime);
        let previous_outbox = outbox(&runtime, &hub.url);
        let command = hub.seed_command(&device, &task, CommandStatus::Running, Action::Run);
        let result = CommandResult {
            id: command.request.id.clone(),
            status: CommandStatus::Succeeded,
            code: "completed".into(),
            changed_files: 1,
            conflicts: 0,
        };
        runtime
            .db
            .put_document(&previous_outbox, &result.id, &result)
            .unwrap();
        settings.allowed_tasks.clear();
        agent::configure(&runtime, settings, &token).unwrap();
        assert_eq!(pairing(&runtime), previous_pairing);
        assert_eq!(outbox(&runtime, &hub.url), previous_outbox);
        let mut agent = Agent::load(runtime.clone(), CancellationToken::new())
            .unwrap()
            .unwrap();
        agent.step().await.unwrap();
        assert_eq!(hub.command(&command.request.id).result.unwrap(), result);
        assert!(runtime
            .db
            .list_documents::<CommandResult>(&previous_outbox)
            .unwrap()
            .is_empty());
        assert!(hub.device(&device).tasks.is_empty());
    }
}

#[tokio::test]
async fn mismatched_pairing_url_is_rejected_before_using_its_token() {
    let (_temp, runtime, _task) = local_task();
    let hub = TestHub::memory().await;
    let settings = config(&runtime, &hub, vec![]);
    let token = hub.register(&settings.device_id).await;
    agent::configure(&runtime, settings.clone(), &token).unwrap();
    let changed = AgentConfig {
        url: "http://127.0.0.1:1".into(),
        ..settings
    };
    runtime
        .db
        .put_document("hub_agent_config", "self", &changed)
        .unwrap();
    let error = Agent::load(runtime.clone(), CancellationToken::new())
        .err()
        .unwrap();
    assert!(error.to_string().contains("does not match"));
    agent::configure(&runtime, changed, &token).unwrap();
    assert!(Agent::load(runtime, CancellationToken::new())
        .unwrap()
        .is_some());
}
