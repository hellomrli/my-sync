use mysync_core::{config::AppPaths, secret::MemorySecretStore, ProviderAccount, ProviderKind};
use mysync_hub::{
    agent::{self, Agent, AgentConfig},
    model::*,
    server::Hub,
};
use mysync_index::Db;
use mysync_providers::mock::MockProvider;
use mysync_runtime::{CreateJobInput, Runtime};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

async fn hub() -> (String, String, reqwest::Client, tokio::task::JoinHandle<()>) {
    let token = mysync_hub::random_token();
    let hub = Hub::new(Arc::new(Db::open_memory().unwrap()), &token).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move {
        axum::serve(listener, hub.router()).await.unwrap();
    });
    (url, token, reqwest::Client::new(), handle)
}

async fn register(client: &reqwest::Client, url: &str, admin: &str, id: &str) -> String {
    client
        .post(format!("{url}/api/devices"))
        .bearer_auth(admin)
        .json(&json!({"id":id,"name":"node"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["token"]
        .as_str()
        .unwrap()
        .into()
}

#[tokio::test]
async fn authentication_scopes_idempotency_and_strict_command_schema() {
    let (url, admin, client, handle) = hub().await;
    assert_eq!(
        client
            .get(format!("{url}/api/devices"))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let device_id = ulid::Ulid::new().to_string();
    let token = register(&client, &url, &admin, &device_id).await;
    assert_eq!(
        client
            .get(format!("{url}/api/devices"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let task = ulid::Ulid::new().to_string();
    let poll = format!("{url}/agent/v1/devices/{device_id}/poll");
    client
        .post(&poll)
        .bearer_auth(&token)
        .json(&PollRequest {
            version: 1,
            tasks: vec![TaskAdvertisement {
                id: task.clone(),
                name: "allowlisted".into(),
                kind: "backup".into(),
            }],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let path = format!("{url}/api/devices/{device_id}/commands");
    let command = CreateCommand {
        id: ulid::Ulid::new().to_string(),
        task_id: task.clone(),
        action: Action::Run,
        dry_run: false,
    };
    let one: Command = client
        .post(&path)
        .bearer_auth(&admin)
        .json(&command)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let two: Command = client
        .post(&path)
        .bearer_auth(&admin)
        .json(&command)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(one.issued_at, two.issued_at);
    let mut dangerous = serde_json::to_value(&command).unwrap();
    dangerous["local_root"] = json!("/etc");
    assert_eq!(
        client
            .post(&path)
            .bearer_auth(&admin)
            .json(&dangerous)
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    let changed = CreateCommand {
        dry_run: true,
        ..command.clone()
    };
    assert_eq!(
        client
            .post(&path)
            .bearer_auth(&admin)
            .json(&changed)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let unknown = CreateCommand {
        id: ulid::Ulid::new().to_string(),
        task_id: ulid::Ulid::new().to_string(),
        ..command.clone()
    };
    assert_eq!(
        client
            .post(&path)
            .bearer_auth(&admin)
            .json(&unknown)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let other_id = ulid::Ulid::new().to_string();
    let other_token = register(&client, &url, &admin, &other_id).await;
    let result = CommandResult {
        id: command.id,
        status: CommandStatus::Succeeded,
        code: "completed".into(),
        changed_files: 1,
        conflicts: 0,
    };
    assert_eq!(
        client
            .post(format!("{url}/agent/v1/devices/{other_id}/result"))
            .bearer_auth(&other_token)
            .json(&result)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let result_path = format!("{url}/agent/v1/devices/{device_id}/result");
    for _ in 0..2 {
        client
            .post(&result_path)
            .bearer_auth(&token)
            .json(&result)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let late = CommandResult {
        status: CommandStatus::Running,
        code: "running".into(),
        ..result
    };
    assert_eq!(
        client
            .post(&result_path)
            .bearer_auth(&token)
            .json(&late)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    client
        .post(format!("{url}/api/devices/{device_id}/revoke"))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        client
            .post(&poll)
            .bearer_auth(&token)
            .json(&PollRequest {
                version: 1,
                tasks: vec![]
            })
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    handle.abort();
}

#[tokio::test]
async fn agent_executes_only_local_task_and_returns_redacted_durable_result() {
    let (url, admin, client, handle) = hub().await;
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(&temp.path().join("state/mysync.db")).unwrap());
    let mock = Arc::new(MockProvider::new());
    let runtime = Runtime::from_parts(
        AppPaths {
            data_dir: temp.path().join("state"),
        },
        db.clone(),
        Arc::new(MemorySecretStore::default()),
        Arc::new(move |_| Ok(mock.clone())),
    )
    .unwrap();
    let account = ProviderAccount::new(ProviderKind::Webdav, "private account");
    db.upsert_account(&account).unwrap();
    std::fs::create_dir_all(temp.path().join("private-source")).unwrap();
    std::fs::write(
        temp.path().join("private-source/secret-name"),
        "not sent to hub",
    )
    .unwrap();
    let job = runtime
        .create_job(CreateJobInput {
            name: "advertised task".into(),
            provider_id: account.id,
            local_root: temp
                .path()
                .join("private-source")
                .to_string_lossy()
                .into_owned(),
            remote_root: "/backup".into(),
            schedule: "manual".into(),
            excludes: vec![],
            includes: vec![],
            delete_mode: "versioned".into(),
            keep_snapshots: 30,
            parallel: 1,
        })
        .unwrap();
    let device = db.device_id().unwrap();
    let token = register(&client, &url, &admin, &device).await;
    agent::configure(
        &runtime,
        AgentConfig {
            url: url.clone(),
            device_id: device.clone(),
            allowed_tasks: vec![job.id.clone()],
            allow_insecure_http: false,
        },
        &token,
    )
    .unwrap();
    let cancel = CancellationToken::new();
    let mut agent = Agent::load(runtime.clone(), cancel).unwrap().unwrap();
    agent.step().await.unwrap();
    let command = CreateCommand {
        id: ulid::Ulid::new().to_string(),
        task_id: job.id.clone(),
        action: Action::Run,
        dry_run: false,
    };
    client
        .post(format!("{url}/api/devices/{device}/commands"))
        .bearer_auth(&admin)
        .json(&command)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let mut status = CommandStatus::Queued;
    for _ in 0..30 {
        agent.step().await.unwrap();
        let commands: Vec<Command> = client
            .get(format!("{url}/api/commands"))
            .bearer_auth(&admin)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        status = commands[0].status;
        let public = serde_json::to_string(&commands).unwrap();
        assert!(
            !public.contains("private-source")
                && !public.contains("secret-name")
                && !public.contains("not sent")
        );
        if status.terminal() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(status, CommandStatus::Succeeded);
    assert_eq!(db.count_snapshots(&job.id).unwrap(), 1);
    client
        .post(format!("{url}/api/devices/{device}/commands"))
        .bearer_auth(&admin)
        .json(&command)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    agent.step().await.unwrap();
    assert_eq!(db.count_snapshots(&job.id).unwrap(), 1);
    handle.abort();
}

#[tokio::test]
async fn a_full_run_queue_still_accepts_cancellation() {
    let (url, admin, client, handle) = hub().await;
    let device = ulid::Ulid::new().to_string();
    let token = register(&client, &url, &admin, &device).await;
    let task = ulid::Ulid::new().to_string();
    client
        .post(format!("{url}/agent/v1/devices/{device}/poll"))
        .bearer_auth(&token)
        .json(&PollRequest {
            version: 1,
            tasks: vec![TaskAdvertisement {
                id: task.clone(),
                name: "task".into(),
                kind: "backup".into(),
            }],
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let endpoint = format!("{url}/api/devices/{device}/commands");
    for _ in 0..64 {
        client
            .post(&endpoint)
            .bearer_auth(&admin)
            .json(&CreateCommand {
                id: ulid::Ulid::new().to_string(),
                task_id: task.clone(),
                action: Action::Run,
                dry_run: false,
            })
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let stop = CreateCommand {
        id: ulid::Ulid::new().to_string(),
        task_id: task,
        action: Action::Cancel,
        dry_run: false,
    };
    client
        .post(&endpoint)
        .bearer_auth(&admin)
        .json(&stop)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let commands: Vec<Command> = client
        .get(format!("{url}/api/commands"))
        .bearer_auth(&admin)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        commands
            .iter()
            .filter(|c| c.status == CommandStatus::Cancelled)
            .count(),
        64
    );
    handle.abort();
}

#[tokio::test]
async fn cancellation_survives_crash_between_running_ack_and_local_start() {
    let (url, admin, client, handle) = hub().await;
    let temp = tempfile::tempdir().unwrap();
    let runtime = Runtime::open(Some(temp.path().join("state"))).unwrap();
    let account = ProviderAccount::new(ProviderKind::Webdav, "not contacted");
    runtime.db.upsert_account(&account).unwrap();
    std::fs::create_dir(temp.path().join("files")).unwrap();
    let job = runtime
        .create_job(CreateJobInput {
            name: "cancel before start".into(),
            provider_id: account.id,
            local_root: temp.path().join("files").to_string_lossy().into_owned(),
            remote_root: "/backup".into(),
            schedule: "manual".into(),
            excludes: vec![],
            includes: vec![],
            delete_mode: "versioned".into(),
            keep_snapshots: 30,
            parallel: 1,
        })
        .unwrap();
    let device = runtime.db.device_id().unwrap();
    let token = register(&client, &url, &admin, &device).await;
    agent::configure(
        &runtime,
        AgentConfig {
            url: url.clone(),
            device_id: device.clone(),
            allowed_tasks: vec![job.id.clone()],
            allow_insecure_http: false,
        },
        &token,
    )
    .unwrap();
    let mut agent = Agent::load(runtime.clone(), CancellationToken::new())
        .unwrap()
        .unwrap();
    agent.step().await.unwrap();
    drop(agent);
    let endpoint = format!("{url}/api/devices/{device}/commands");
    let run = CreateCommand {
        id: ulid::Ulid::new().to_string(),
        task_id: job.id.clone(),
        action: Action::Run,
        dry_run: false,
    };
    client
        .post(&endpoint)
        .bearer_auth(&admin)
        .json(&run)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    client
        .post(format!("{url}/agent/v1/devices/{device}/result"))
        .bearer_auth(&token)
        .json(&CommandResult {
            id: run.id.clone(),
            status: CommandStatus::Running,
            code: "running".into(),
            changed_files: 0,
            conflicts: 0,
        })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let stop = CreateCommand {
        id: ulid::Ulid::new().to_string(),
        action: Action::Cancel,
        ..run.clone()
    };
    client
        .post(&endpoint)
        .bearer_auth(&admin)
        .json(&stop)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let mut agent = Agent::load(runtime.clone(), CancellationToken::new())
        .unwrap()
        .unwrap();
    let mut final_status = CommandStatus::Running;
    for _ in 0..30 {
        agent.step().await.unwrap();
        let commands: Vec<Command> = client
            .get(format!("{url}/api/commands"))
            .bearer_auth(&admin)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        final_status = commands
            .iter()
            .find(|c| c.request.id == run.id)
            .unwrap()
            .status;
        if final_status.terminal() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(final_status, CommandStatus::Cancelled);
    assert_eq!(runtime.db.count_snapshots(&job.id).unwrap(), 0);
    assert_eq!(
        runtime
            .db
            .get_run::<mysync_runtime::RunRecord>(&run.id)
            .unwrap()
            .unwrap()
            .status,
        mysync_runtime::RunStatus::Cancelled
    );
    handle.abort();
}
