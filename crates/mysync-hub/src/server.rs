use crate::{model::*, random_token, token_hash, token_matches};
use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use mysync_index::Db;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

pub struct Hub {
    db: Arc<Db>,
    admin_hash: String,
    mutation: Mutex<()>,
}

pub async fn serve(
    hub: Arc<Hub>,
    bind: std::net::SocketAddr,
    cancel: tokio_util::sync::CancellationToken,
) -> crate::Result<()> {
    let listener = tokio::net::TcpListener::bind(bind).await?;
    axum::serve(listener, hub.router())
        .with_graceful_shutdown(cancel.cancelled_owned())
        .await?;
    Ok(())
}

#[derive(Debug)]
pub struct ApiError(StatusCode, &'static str);
type ApiResult<T> = std::result::Result<T, ApiError>;

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.1}))).into_response()
    }
}
impl From<mysync_index::IndexError> for ApiError {
    fn from(error: mysync_index::IndexError) -> Self {
        tracing::error!(%error, "Hub database error");
        Self(StatusCode::INTERNAL_SERVER_ERROR, "storage_error")
    }
}

impl Hub {
    pub fn new(db: Arc<Db>, admin_token: &str) -> crate::Result<Arc<Self>> {
        if !(32..=256).contains(&admin_token.len()) {
            return Err(crate::Error::Other(
                "Use a high-entropy admin token (32+ characters)".into(),
            ));
        }
        Ok(Arc::new(Self {
            db,
            admin_hash: token_hash(admin_token),
            mutation: Mutex::new(()),
        }))
    }

    fn admin(&self, headers: &HeaderMap) -> ApiResult<()> {
        if token_matches(bearer(headers)?, &self.admin_hash) {
            Ok(())
        } else {
            Err(ApiError(StatusCode::UNAUTHORIZED, "unauthorized"))
        }
    }

    fn device(&self, id: &str, headers: &HeaderMap) -> ApiResult<Device> {
        let token = bearer(headers)?;
        let device: Device = self
            .db
            .get_document("hub_device", id)?
            .ok_or(ApiError(StatusCode::UNAUTHORIZED, "unauthorized"))?;
        if device.revoked || !token_matches(token, &device.token_hash) {
            return Err(ApiError(StatusCode::UNAUTHORIZED, "unauthorized"));
        }
        Ok(device)
    }

    pub fn router(self: &Arc<Self>) -> Router {
        Router::new()
            .route(
                "/",
                get(|| async { Html(include_str!("../web/index.html")) }),
            )
            .route(
                "/workbench.js",
                get(|| async {
                    (
                        [("content-type", "text/javascript; charset=utf-8")],
                        include_str!("../web/workbench.js"),
                    )
                }),
            )
            .route(
                "/style.css",
                get(|| async {
                    (
                        [("content-type", "text/css; charset=utf-8")],
                        include_str!("../web/style.css"),
                    )
                }),
            )
            .route(
                "/health",
                get(|| async { Json(json!({"ok": true, "protocol": PROTOCOL_VERSION})) }),
            )
            .route("/api/devices", get(list_devices).post(register_device))
            .route("/api/devices/{id}/revoke", post(revoke_device))
            .route("/api/devices/{id}/rotate-token", post(rotate_device_token))
            .route("/api/devices/{id}/commands", post(create_command))
            .route("/api/commands", get(list_commands))
            .route("/agent/v1/devices/{id}/poll", post(poll))
            .route("/agent/v1/devices/{id}/result", post(result))
            .layer(DefaultBodyLimit::max(64 * 1024))
            .layer(middleware::from_fn(security_headers))
            .with_state(self.clone())
    }
}

fn bearer(headers: &HeaderMap) -> ApiResult<&str> {
    let token = headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .filter(|s| (32..=256).contains(&s.len()));
    token.ok_or(ApiError(StatusCode::UNAUTHORIZED, "unauthorized"))
}

fn valid_id(id: &str) -> ApiResult<()> {
    ulid::Ulid::from_string(id).map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid_id"))?;
    Ok(())
}

async fn security_headers(request: axum::extract::Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert("content-security-policy", HeaderValue::from_static("default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"));
    headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    headers.insert("x-frame-options", HeaderValue::from_static("DENY"));
    headers.insert("referrer-policy", HeaderValue::from_static("no-referrer"));
    headers.insert("cache-control", HeaderValue::from_static("no-store"));
    response
}

async fn list_devices(State(hub): State<Arc<Hub>>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    hub.admin(&headers)?;
    let devices: Vec<Device> = hub.db.list_documents("hub_device")?;
    Ok(Json(json!(devices.into_iter().map(|d| json!({"id": d.id, "name": d.name, "revoked": d.revoked, "last_seen": d.last_seen, "tasks": d.tasks})).collect::<Vec<_>>())))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterDevice {
    id: String,
    name: String,
}

async fn register_device(
    State(hub): State<Arc<Hub>>,
    headers: HeaderMap,
    Json(input): Json<RegisterDevice>,
) -> ApiResult<Json<Value>> {
    hub.admin(&headers)?;
    valid_id(&input.id)?;
    if input.name.trim().is_empty() || input.name.len() > 200 {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid_name"));
    }
    let _lock = hub.mutation.lock();
    if hub
        .db
        .get_document::<Device>("hub_device", &input.id)?
        .is_some()
    {
        return Err(ApiError(StatusCode::CONFLICT, "device_exists"));
    }
    if hub.db.list_documents::<Device>("hub_device")?.len() >= 1000 {
        return Err(ApiError(StatusCode::CONFLICT, "device_limit"));
    }
    let token = random_token();
    let device = Device {
        id: input.id.clone(),
        name: input.name,
        token_hash: token_hash(&token),
        revoked: false,
        last_seen: None,
        tasks: vec![],
    };
    hub.db.put_document("hub_device", &device.id, &device)?;
    Ok(Json(json!({"id": input.id, "token": token})))
}

async fn revoke_device(
    State(hub): State<Arc<Hub>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    hub.admin(&headers)?;
    valid_id(&id)?;
    let _lock = hub.mutation.lock();
    let mut device: Device = hub
        .db
        .get_document("hub_device", &id)?
        .ok_or(ApiError(StatusCode::NOT_FOUND, "device_not_found"))?;
    device.revoked = true;
    device.tasks.clear();
    reset_device_access(&hub, &device, "device_revoked")?;
    Ok(Json(json!({"ok": true})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RotateDeviceToken {
    #[serde(default)]
    reactivate: bool,
}

async fn rotate_device_token(
    State(hub): State<Arc<Hub>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<RotateDeviceToken>,
) -> ApiResult<Json<Value>> {
    hub.admin(&headers)?;
    valid_id(&id)?;
    let _lock = hub.mutation.lock();
    let mut device: Device = hub
        .db
        .get_document("hub_device", &id)?
        .ok_or(ApiError(StatusCode::NOT_FOUND, "device_not_found"))?;
    if device.revoked && !input.reactivate {
        return Err(ApiError(StatusCode::FORBIDDEN, "device_revoked"));
    }
    let token = random_token();
    device.token_hash = token_hash(&token);
    device.revoked = false;
    device.last_seen = None;
    device.tasks.clear();
    reset_device_access(&hub, &device, "credentials_rotated")?;
    Ok(Json(json!({"id": id, "token": token})))
}

fn reset_device_access(hub: &Hub, device: &Device, code: &str) -> ApiResult<()> {
    let mut commands: Vec<Command> = hub
        .db
        .list_documents::<Command>("hub_command")?
        .into_iter()
        .filter(|command| command.device_id == device.id && !command.status.terminal())
        .collect();
    for command in &mut commands {
        // Already delivered work may still be running offline; never report it
        // as successfully cancelled or replay it under replacement credentials.
        command.status = if command.status == CommandStatus::Queued {
            CommandStatus::Rejected
        } else {
            CommandStatus::Failed
        };
        command.result = Some(CommandResult {
            id: command.request.id.clone(),
            status: command.status,
            code: code.into(),
            changed_files: 0,
            conflicts: 0,
        });
    }
    let mut documents = vec![("hub_device", device.id.as_str(), json!(device))];
    documents.extend(
        commands
            .iter()
            .map(|command| ("hub_command", command.request.id.as_str(), json!(command))),
    );
    hub.db.put_documents(&documents)?;
    Ok(())
}

async fn create_command(
    State(hub): State<Arc<Hub>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<CreateCommand>,
) -> ApiResult<Json<Command>> {
    hub.admin(&headers)?;
    valid_id(&input.id)?;
    valid_id(&input.task_id)?;
    let _lock = hub.mutation.lock();
    let device: Device = hub
        .db
        .get_document("hub_device", &id)?
        .ok_or(ApiError(StatusCode::NOT_FOUND, "device_not_found"))?;
    if device.revoked {
        return Err(ApiError(StatusCode::FORBIDDEN, "device_revoked"));
    }
    if let Some(command) = hub.db.get_document::<Command>("hub_command", &input.id)? {
        return if command.device_id == id && command.request == input {
            Ok(Json(command))
        } else {
            Err(ApiError(StatusCode::CONFLICT, "command_id_reused"))
        };
    }
    if !device.tasks.iter().any(|task| task.id == input.task_id) {
        return Err(ApiError(StatusCode::FORBIDDEN, "task_not_advertised"));
    }
    let all: Vec<Command> = hub.db.list_documents("hub_command")?;
    if input.action == Action::Run
        && all
            .iter()
            .filter(|c| {
                c.device_id == id && c.request.action == Action::Run && !c.status.terminal()
            })
            .count()
            >= 64
    {
        return Err(ApiError(StatusCode::CONFLICT, "queue_full"));
    }
    if input.action == Action::Cancel {
        // Reserve a separate cancellation lane; a full run queue must never
        // prevent stopping work. One pending cancel per task bounds this lane.
        let pending: Vec<_> = all
            .iter()
            .filter(|c| {
                c.device_id == id && c.request.action == Action::Cancel && !c.status.terminal()
            })
            .collect();
        if pending.len() >= 128 || pending.iter().any(|c| c.request.task_id == input.task_id) {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "cancel_already_queued_or_full",
            ));
        }
        for mut queued in all.into_iter().filter(|c| {
            c.device_id == id
                && c.request.task_id == input.task_id
                && c.request.action == Action::Run
                && matches!(c.status, CommandStatus::Queued | CommandStatus::Delivered)
        }) {
            queued.status = CommandStatus::Cancelled;
            queued.result = Some(CommandResult {
                id: queued.request.id.clone(),
                status: CommandStatus::Cancelled,
                code: "cancelled".into(),
                changed_files: 0,
                conflicts: 0,
            });
            hub.db
                .put_document("hub_command", &queued.request.id, &queued)?;
        }
    }
    let command = Command {
        device_id: id,
        request: input,
        issued_at: Utc::now(),
        status: CommandStatus::Queued,
        result: None,
    };
    hub.db
        .put_document("hub_command", &command.request.id, &command)?;
    Ok(Json(command))
}

async fn list_commands(
    State(hub): State<Arc<Hub>>,
    headers: HeaderMap,
) -> ApiResult<Json<Vec<Command>>> {
    hub.admin(&headers)?;
    let mut commands: Vec<Command> = hub.db.list_documents("hub_command")?;
    commands.sort_by_key(|c| std::cmp::Reverse(c.issued_at));
    commands.truncate(500);
    Ok(Json(commands))
}

async fn poll(
    State(hub): State<Arc<Hub>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<PollRequest>,
) -> ApiResult<Json<PollResponse>> {
    let _lock = hub.mutation.lock();
    let mut device = hub.device(&id, &headers)?;
    if input.version != PROTOCOL_VERSION {
        return Err(ApiError(StatusCode::CONFLICT, "unsupported_protocol"));
    }
    if input.tasks.len() > 128 {
        return Err(ApiError(StatusCode::BAD_REQUEST, "task_limit"));
    }
    for task in &input.tasks {
        valid_id(&task.id)?;
        if task.name.len() > 200 || !matches!(task.kind.as_str(), "backup" | "sync") {
            return Err(ApiError(StatusCode::BAD_REQUEST, "invalid_task"));
        }
    }
    device.last_seen = Some(Utc::now());
    device.tasks = input.tasks;
    hub.db.put_document("hub_device", &id, &device)?;
    let mut commands: Vec<Command> = hub
        .db
        .list_documents::<Command>("hub_command")?
        .into_iter()
        .filter(|c| c.device_id == id && !c.status.terminal())
        .collect();
    commands.sort_by_key(|c| (c.request.action != Action::Cancel, c.issued_at));
    commands.truncate(64);
    for command in &mut commands {
        if command.status == CommandStatus::Queued {
            command.status = CommandStatus::Delivered;
            hub.db
                .put_document("hub_command", &command.request.id, command)?;
        }
    }
    Ok(Json(PollResponse {
        version: PROTOCOL_VERSION,
        commands,
    }))
}

async fn result(
    State(hub): State<Arc<Hub>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<CommandResult>,
) -> ApiResult<Json<Value>> {
    let _lock = hub.mutation.lock();
    hub.device(&id, &headers)?;
    if !matches!(
        input.code.as_str(),
        "running"
            | "completed"
            | "failed"
            | "cancelled"
            | "task_not_allowed"
            | "invalid_command"
            | "interrupted"
    ) || matches!(
        input.status,
        CommandStatus::Queued | CommandStatus::Delivered
    ) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "invalid_result"));
    }
    let mut command: Command = hub
        .db
        .get_document("hub_command", &input.id)?
        .ok_or(ApiError(StatusCode::NOT_FOUND, "command_not_found"))?;
    if command.device_id != id {
        return Err(ApiError(StatusCode::FORBIDDEN, "wrong_device"));
    }
    if command.status.terminal() {
        if command.result.as_ref() != Some(&input) {
            return Err(ApiError(StatusCode::CONFLICT, "terminal_result_changed"));
        }
    } else {
        command.status = input.status;
        command.result = Some(input);
        hub.db
            .put_document("hub_command", &command.request.id, &command)?;
    }
    Ok(Json(json!({"ok": true})))
}
