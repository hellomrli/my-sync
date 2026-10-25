use crate::{model::*, Error, Result};
use mysync_core::{event::NoopSink, lock::OperationLock, Secret, SnapshotStatus, Trigger};
use mysync_runtime::{RunRecord, RunStatus, Runtime, SyncOptions};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentConfig {
    pub url: String,
    pub device_id: String,
    pub allowed_tasks: Vec<String>,
    #[serde(default)]
    pub allow_insecure_http: bool,
}

pub struct Agent {
    runtime: Runtime,
    config: AgentConfig,
    token: String,
    http: reqwest::Client,
    active: HashMap<String, tokio::task::JoinHandle<Result<()>>>,
    cancel: CancellationToken,
    outbox: String,
    _lock: Arc<OperationLock>,
}

pub fn configure(runtime: &Runtime, mut config: AgentConfig, token: &str) -> Result<()> {
    let _lock = runtime.task_lock("hub-agent")?;
    validate_url(&config.url, config.allow_insecure_http)?;
    if config.device_id != runtime.db.device_id()? {
        return Err(Error::Other(
            "Agent device ID must match this installation".into(),
        ));
    }
    if !(32..=256).contains(&token.len()) || config.allowed_tasks.len() > 128 {
        return Err(Error::Other("Invalid token or allowlist size".into()));
    }
    config.allowed_tasks.sort();
    config.allowed_tasks.dedup();
    for id in &config.allowed_tasks {
        ulid::Ulid::from_string(id).map_err(|_| Error::Other("Invalid task ID".into()))?;
        if runtime.db.get_job(id)?.is_none() && runtime.sync_task(id).is_err() {
            return Err(Error::Other(format!(
                "Only existing local tasks can be authorized: {id}"
            )));
        }
    }
    let mut secret = Secret::new();
    secret.set("token", token);
    runtime.set_service_secret("hub-agent", &secret)?;
    config.url = config.url.trim_end_matches('/').to_string();
    runtime
        .db
        .put_document("hub_agent_config", "self", &config)?;
    Ok(())
}

fn validate_url(raw: &str, allow_http: bool) -> Result<()> {
    let url = url::Url::parse(raw).map_err(|_| Error::Other("Invalid hub URL".into()))?;
    let loopback = url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if (url.scheme() != "https" && !(url.scheme() == "http" && (loopback || allow_http)))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::Other("Use HTTPS (HTTP only on loopback or with an explicit insecure opt-in); no credentials/query in URL".into()));
    }
    Ok(())
}

impl Agent {
    /// Mobile wakeups drain available commands, without promising an always-on
    /// background service. Keep the platform foreground execution alive here.
    pub async fn run_once(mut self) -> Result<()> {
        let result = loop {
            if self.cancel.is_cancelled() {
                break Ok(());
            }
            if let Err(error) = self.step().await {
                break Err(error);
            }
            if self.active.is_empty() {
                break Ok(());
            }
            tokio::select! {
                _ = self.cancel.cancelled() => {},
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        };
        self.cancel.cancel();
        for (_, handle) in self.active.drain() {
            let _ = handle.await;
        }
        let _ = self.flush_outbox().await;
        result
    }
    pub fn load(runtime: Runtime, cancel: CancellationToken) -> Result<Option<Self>> {
        let Some(config) = runtime
            .db
            .get_document::<AgentConfig>("hub_agent_config", "self")?
        else {
            return Ok(None);
        };
        validate_url(&config.url, config.allow_insecure_http)?;
        if config.device_id != runtime.db.device_id()? {
            return Err(Error::Other("Agent belongs to another installation".into()));
        }
        let token = runtime
            .service_secret("hub-agent")?
            .and_then(|secret| secret.get("token").map(str::to_string))
            .ok_or_else(|| Error::Other("Missing hub device token".into()))?;
        let lock = runtime.task_lock("hub-agent")?;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()?;
        let outbox = format!(
            "agent_outbox:{}",
            mysync_core::hash::blake3_hex(config.url.as_bytes())
        );
        Ok(Some(Self {
            runtime,
            config,
            token,
            http,
            active: HashMap::new(),
            cancel,
            outbox,
            _lock: Arc::new(lock),
        }))
    }

    pub async fn serve(mut self) -> Result<()> {
        while !self.cancel.is_cancelled() {
            if let Err(error) = self.step().await {
                tracing::warn!(%error, "Hub unavailable; local schedules remain independent");
            }
            tokio::select! {
                _ = self.cancel.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_secs(3)) => {}
            }
        }
        self.cancel.cancel();
        for (_, handle) in self.active.drain() {
            match handle.await {
                Ok(Ok(())) => {}
                other => tracing::warn!(?other, "Agent run shutdown"),
            }
        }
        let _ = self.flush_outbox().await;
        Ok(())
    }

    pub async fn step(&mut self) -> Result<()> {
        let finished = self
            .active
            .iter()
            .filter(|(_, task)| task.is_finished())
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        for id in finished {
            if let Some(handle) = self.active.remove(&id) {
                handle
                    .await
                    .map_err(|_| Error::Other("Agent executor interrupted".into()))??;
            }
        }
        self.flush_outbox().await?;
        let mut tasks = Vec::new();
        for id in &self.config.allowed_tasks {
            let descriptor = if let Some(job) = self.runtime.db.get_job(id)? {
                Some((job.name, "backup"))
            } else {
                self.runtime
                    .sync_task(id)
                    .ok()
                    .map(|task| (task.name, "sync"))
            };
            if let Some((name, kind)) = descriptor {
                tasks.push(TaskAdvertisement {
                    id: id.clone(),
                    name: name.chars().take(60).collect(),
                    kind: kind.into(),
                });
            }
        }
        let response = self
            .http
            .post(self.endpoint("poll"))
            .bearer_auth(&self.token)
            .json(&PollRequest {
                version: PROTOCOL_VERSION,
                tasks,
            })
            .send()
            .await?;
        let mut poll: PollResponse = response_json(response).await?;
        if poll.version != PROTOCOL_VERSION || poll.commands.len() > 64 {
            return Err(Error::Other(
                "Unsupported or oversized hub protocol response".into(),
            ));
        }
        let run_commands = poll
            .commands
            .iter()
            .filter(|command| command.request.action == Action::Run)
            .map(|command| {
                (
                    command.request.id.clone(),
                    command.request.task_id.clone(),
                    command.issued_at,
                )
            })
            .collect::<Vec<_>>();
        // Cancellation must be handled even while a long transfer is running.
        poll.commands
            .sort_by_key(|command| command.request.action != Action::Cancel);
        for command in poll.commands {
            if self.cancel.is_cancelled() {
                break;
            }
            let id = &command.request.id;
            if self.active.contains_key(id) {
                continue;
            }
            if ulid::Ulid::from_string(id).is_err() || command.device_id != self.config.device_id {
                return Err(Error::Other("Invalid command envelope".into()));
            }
            if !self.config.allowed_tasks.contains(&command.request.task_id) {
                self.save_result(&simple_result(
                    id,
                    CommandStatus::Rejected,
                    "task_not_allowed",
                ))?;
                continue;
            }
            if command.request.action == Action::Cancel {
                let kind = format!("{}_cancel_before", self.outbox);
                let previous = self
                    .runtime
                    .db
                    .get_document::<chrono::DateTime<chrono::Utc>>(
                        &kind,
                        &command.request.task_id,
                    )?;
                let cutoff = previous.map_or(command.issued_at, |old| old.max(command.issued_at));
                self.runtime
                    .db
                    .put_document(&kind, &command.request.task_id, &cutoff)?;
                self.runtime.cancel_task(&command.request.task_id)?;
                for (run_id, task_id, issued_at) in &run_commands {
                    if task_id == &command.request.task_id && *issued_at <= command.issued_at {
                        self.runtime.cancel_run(run_id)?;
                    }
                }
                self.save_result(&simple_result(id, CommandStatus::Succeeded, "completed"))?;
                continue;
            }
            if !self.active.is_empty() {
                continue;
            }
            if self
                .runtime
                .db
                .get_document::<chrono::DateTime<chrono::Utc>>(
                    &format!("{}_cancel_before", self.outbox),
                    &command.request.task_id,
                )?
                .is_some_and(|cutoff| command.issued_at <= cutoff)
            {
                self.runtime.cancel_run(id)?;
            }
            self.send_result(&simple_result(id, CommandStatus::Running, "running"))
                .await?;
            let runtime = self.runtime.clone();
            let cancel = self.cancel.child_token();
            let outbox = self.outbox.clone();
            let executor_lock = self._lock.clone();
            let request = command.request;
            self.active.insert(request.id.clone(), tokio::spawn(async move {
                // Keep exclusive agent ownership until detached work has stopped.
                let _executor_lock = executor_lock;
                let mut output = simple_result(&request.id, CommandStatus::Failed, "failed");
                if runtime.db.get_job(&request.task_id)?.is_some() {
                    match runtime.run_backup_id(&request.task_id, mysync_engine::RunOptions { dry_run: request.dry_run, cancel: cancel.clone(), ..Default::default() }, Arc::new(NoopSink), &request.id).await {
                        Ok(report) => {
                            output.status = match report.status { SnapshotStatus::Ok => CommandStatus::Succeeded, SnapshotStatus::Cancelled => CommandStatus::Cancelled, _ => CommandStatus::Failed };
                            output.changed_files = report.stats.uploaded_files + report.stats.deleted_remote;
                        }
                        Err(error) => tracing::warn!(%error, "Remote-requested backup did not complete; details remain local"),
                    }
                } else if runtime.sync_task(&request.task_id).is_ok() {
                    match runtime.run_sync_id(&request.task_id, SyncOptions { dry_run: request.dry_run, cancel: cancel.clone() }, Trigger::Manual, Arc::new(NoopSink), &request.id).await {
                        Ok(report) => { output.status = CommandStatus::Succeeded; output.changed_files = report.copied + report.deleted; output.conflicts = report.conflicts.len() as u64; }
                        Err(error) => tracing::warn!(%error, "Remote-requested sync did not complete; details remain local"),
                    }
                } else { output.status = CommandStatus::Rejected; }
                if cancel.is_cancelled() && output.status != CommandStatus::Succeeded { output.status = CommandStatus::Cancelled; }
                output.code = match output.status { CommandStatus::Succeeded => "completed", CommandStatus::Cancelled => "cancelled", CommandStatus::Rejected => "task_not_allowed", _ => "failed" }.into();
                if let Some(record) = runtime.db.get_run::<RunRecord>(&request.id)? {
                    if record.status == RunStatus::Interrupted { output.status = CommandStatus::Failed; output.code = "interrupted".into(); }
                    if record.status == RunStatus::Cancelled { output.status = CommandStatus::Cancelled; output.code = "cancelled".into(); }
                }
                runtime.db.put_document(&outbox, &output.id, &output)?;
                Ok(())
            }));
        }
        self.flush_outbox().await
    }

    fn save_result(&self, result: &CommandResult) -> Result<()> {
        self.runtime
            .db
            .put_document(&self.outbox, &result.id, result)?;
        Ok(())
    }

    async fn flush_outbox(&self) -> Result<()> {
        for result in self
            .runtime
            .db
            .list_documents::<CommandResult>(&self.outbox)?
        {
            self.send_result(&result).await?;
            self.runtime.db.delete_document(&self.outbox, &result.id)?;
        }
        Ok(())
    }

    fn endpoint(&self, operation: &str) -> String {
        format!(
            "{}/agent/v1/devices/{}/{operation}",
            self.config.url, self.config.device_id
        )
    }

    async fn send_result(&self, result: &CommandResult) -> Result<()> {
        let response = self
            .http
            .post(self.endpoint("result"))
            .bearer_auth(&self.token)
            .json(result)
            .send()
            .await?;
        let _: serde_json::Value = response_json(response).await?;
        Ok(())
    }
}

impl Drop for Agent {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn simple_result(id: &str, status: CommandStatus, code: &str) -> CommandResult {
    CommandResult {
        id: id.into(),
        status,
        code: code.into(),
        changed_files: 0,
        conflicts: 0,
    }
}

async fn response_json<T: serde::de::DeserializeOwned>(
    mut response: reqwest::Response,
) -> Result<T> {
    if !response.status().is_success() {
        return Err(Error::Other(format!(
            "Hub returned HTTP {}",
            response.status().as_u16()
        )));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes.len() + chunk.len() > 512 * 1024 {
            return Err(Error::Other("Hub response exceeds size limit".into()));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(serde_json::from_slice(&bytes)?)
}
