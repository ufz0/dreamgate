use std::collections::HashMap;
use std::time::Duration;

use axum::extract::State as AxumState;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use crate::api::{error, server_error};
use crate::auth::Caller;
use crate::registry::{self, Connection, Listed};
use crate::state::State;

// What a client can be told about a model beyond its id. A value nobody stated is None and is left out of every
// answer, never filled in: a client that reads no context window falls back to its own setting, while one that
// reads a made-up window trusts it. The names are the ones OpenRouter uses, because its shape is the one clients
// read these from.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Metadata {
    // The most tokens one request may hold, input and output together. An engine that splits its context over
    // slots states the share of one slot, not the sum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_length: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_completion_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supported_efforts: Option<Vec<String>>,
}

impl Metadata {
    // What a model's entry in an OpenAI-shaped list says about it. Each name is one a server is known to send:
    // `context_length` from a llama.cpp router, Strata, Basalt and OpenRouter, `meta.n_ctx` from a llama.cpp server,
    // where it is the context of one slot, and `max_model_len` from vLLM. `meta.n_ctx_train` is not read, because it
    // is what the model was trained for and not what the server was started with. The output limit is OpenRouter's
    // `top_provider.max_completion_tokens` or Strata's `limit.output`.
    pub fn from_entry(entry: &Value) -> Metadata {
        Metadata {
            context_length: positive(entry.get("context_length"))
                .or_else(|| positive(entry.pointer("/meta/n_ctx")))
                .or_else(|| positive(entry.get("max_model_len"))),
            max_completion_tokens: positive(entry.pointer("/top_provider/max_completion_tokens"))
                .or_else(|| positive(entry.pointer("/limit/output"))),
            supported_efforts: efforts(entry.pointer("/reasoning/supported_efforts")),
        }
    }

    // These values, with the other's where one is not known.
    pub fn or(self, other: &Metadata) -> Metadata {
        Metadata {
            context_length: self.context_length.or(other.context_length),
            max_completion_tokens: self.max_completion_tokens.or(other.max_completion_tokens),
            supported_efforts: self
                .supported_efforts
                .or_else(|| other.supported_efforts.clone()),
        }
    }

    // Writes what is known onto an entry of the model list, in OpenRouter's shape.
    pub fn describe(&self, entry: &mut Value) {
        if let Some(context) = self.context_length {
            entry["context_length"] = json!(context);
        }
        if let Some(output) = self.max_completion_tokens {
            entry["top_provider"] = json!({ "max_completion_tokens": output });
        }
        if let Some(efforts) = &self.supported_efforts {
            entry["reasoning"] = json!({ "supported_efforts": efforts });
        }
    }
}

// An engine that does not know a size can state it as 0, so only a positive number is one.
fn positive(value: Option<&Value>) -> Option<i64> {
    value.and_then(Value::as_i64).filter(|number| *number > 0)
}

// An empty list says a template has no levels to choose from, which leaves nothing to offer.
fn efforts(value: Option<&Value>) -> Option<Vec<String>> {
    let levels: Vec<String> = value?
        .as_array()?
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect();
    (!levels.is_empty()).then_some(levels)
}

// Short, because it is read after the model list within the same check, and what it adds is kept from the last check
// when it does not come.
const DETAIL_TIMEOUT: Duration = Duration::from_secs(3);

// Some engines say part of this outside their model list, so the ones that name themselves in it are asked for the
// rest: llama.cpp lists the reasoning levels of its chat template at `/props`, and a Strata whose list carries no
// context states it at `/health`, for one slot. Any other upstream is not asked, because a path it does not serve
// would only be a failed request every round. When the engine does not answer, what the last check read stands.
pub async fn complete(st: &State, connection: &Connection, list: &Value, listed: &mut [Listed]) {
    let owner = list
        .pointer("/data/0/owned_by")
        .and_then(Value::as_str)
        .unwrap_or_default();
    // A llama.cpp server lists the one model it runs. A router lists several and `/props` describes none of them;
    // asking it about one by name could load that model, so its levels stay unknown.
    let answered = if owner == "llamacpp" && listed.len() == 1 {
        let props = detail(st, connection, "props").await;
        if let Some(props) = &props {
            let read = Metadata {
                context_length: positive(props.pointer("/default_generation_settings/n_ctx")),
                max_completion_tokens: None,
                supported_efforts: efforts(
                    props.pointer("/chat_template_caps/reasoning_effort_levels"),
                ),
            };
            listed[0].metadata = std::mem::take(&mut listed[0].metadata).or(&read);
        }
        props.is_some()
    } else if owner.starts_with("strata")
        && listed
            .iter()
            .all(|model| model.metadata.context_length.is_none())
    {
        let health = detail(st, connection, "health").await;
        if let Some(health) = &health {
            let read = Metadata {
                context_length: positive(health.get("max_context")),
                ..Metadata::default()
            };
            let running = health.get("model").and_then(Value::as_str);
            for model in listed
                .iter_mut()
                .filter(|model| running == Some(model.id.as_str()))
            {
                model.metadata = std::mem::take(&mut model.metadata).or(&read);
            }
        }
        health.is_some()
    } else {
        true
    };
    if answered {
        return;
    }
    for model in listed {
        let last = connection
            .models
            .iter()
            .flatten()
            .find(|last| last.id == model.id);
        if let Some(last) = last {
            model.metadata = std::mem::take(&mut model.metadata).or(&last.metadata);
        }
    }
}

// Both paths are at the server's root rather than under `/v1`.
async fn detail(st: &State, connection: &Connection, path: &str) -> Option<Value> {
    let base = connection.base_url.trim_end_matches('/');
    let root = base.strip_suffix("/v1").unwrap_or(base);
    let request = st.http.get(format!("{root}/{path}"));
    let response = registry::authorized(request, connection, None)
        .timeout(DETAIL_TIMEOUT)
        .send()
        .await
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    response.json().await.ok()
}

// What an admin set about a model, by its id. It belongs to the model rather than to a connection, so it stands when
// its connection is removed and made again.
#[derive(Clone, Debug, Default)]
pub struct Override {
    pub values: Metadata,
    // Left out of the model list for everyone. A request that names the model is still sent.
    pub disabled: bool,
    // Kept to the admins and the accounts it is given to, in the list and for every request.
    pub private: bool,
}

pub async fn overrides(st: &State) -> Result<HashMap<String, Override>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT model, context_length, max_completion_tokens, supported_efforts, disabled, private \
         FROM model_overrides",
    )
    .fetch_all(&st.pool)
    .await?;
    Ok(rows
        .iter()
        .map(|row| (row.get::<String, _>("model"), row_to_override(row)))
        .collect())
}

fn row_to_override(row: &SqliteRow) -> Override {
    Override {
        values: Metadata {
            context_length: row.get::<Option<i64>, _>("context_length"),
            max_completion_tokens: row.get::<Option<i64>, _>("max_completion_tokens"),
            supported_efforts: row
                .get::<Option<String>, _>("supported_efforts")
                .and_then(|text| serde_json::from_str(&text).ok()),
        },
        disabled: row.get::<i64, _>("disabled") != 0,
        private: row.get::<i64, _>("private") != 0,
    }
}

// The private models an account may not use: none for an admin, and for anyone else those it was not given. Both are
// read on every request rather than kept with the key, so an account that stops being an admin, or that a model is
// taken from, loses it at once.
pub async fn withheld(st: &State, user_id: i64) -> Result<Vec<String>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT model FROM model_overrides WHERE private = 1 \
         AND NOT EXISTS (SELECT 1 FROM users WHERE id = ?1 AND role = 'admin') \
         AND NOT EXISTS (SELECT 1 FROM model_access AS given WHERE given.user_id = ?1 \
         AND model_overrides.model IN (given.model, given.model || ':latest'))",
    )
    .bind(user_id)
    .fetch_all(&st.pool)
    .await?;
    Ok(rows.iter().map(|row| row.get("model")).collect())
}

// The name a model's accounts are kept under, which is the same for both names it answers to.
fn plain_name(model: &str) -> &str {
    model.strip_suffix(":latest").unwrap_or(model)
}

// The accounts each private model is given to, by its plain name.
async fn given(st: &State) -> Result<HashMap<String, Vec<i64>>, sqlx::Error> {
    let rows = sqlx::query("SELECT model, user_id FROM model_access ORDER BY user_id")
        .fetch_all(&st.pool)
        .await?;
    let mut given: HashMap<String, Vec<i64>> = HashMap::new();
    for row in &rows {
        given
            .entry(row.get("model"))
            .or_default()
            .push(row.get("user_id"));
    }
    Ok(given)
}

pub fn is_withheld(withheld: &[String], model: &str) -> bool {
    withheld
        .iter()
        .any(|private| registry::same_model(private, model))
}

// Whether a connection may be sent this model for an account these are withheld from. The private name is not the only
// way to reach a private model: an engine that runs one model answers to any name with it, and to none. So a
// connection that lists a private model is only sent a name it lists. An answer that is no list, or lists
// nothing, does not open it: the last list that named a model still counts, because an engine that loads one can say
// either and answer all the same.
pub fn refuses(withheld: &[String], connection: &Connection, sent: Option<&str>) -> bool {
    let mut listed = connection
        .models
        .as_ref()
        .filter(|models| !models.is_empty())
        .or(connection.last_models.as_ref())
        .into_iter()
        .flatten();
    let lists_private = listed
        .clone()
        .any(|listed| is_withheld(withheld, &listed.id));
    match sent {
        Some(sent) => {
            is_withheld(withheld, sent)
                || (lists_private && !listed.any(|listed| registry::same_model(&listed.id, sent)))
        }
        None => lists_private,
    }
}

// What is known about a model on the connection it would be sent to: each value set by hand, or else the one that
// connection gave. Another connection's values are not borrowed when this one does not list the model, because they
// describe an engine the request does not reach. Either may be kept under the model's `:latest` name, which is only
// looked for when the name itself is not there.
pub fn of(connection: &Connection, model: &str, overrides: &HashMap<String, Override>) -> Metadata {
    let listed = || connection.models.iter().flatten();
    let detected = listed()
        .find(|listed| listed.id == model)
        .or_else(|| listed().find(|listed| registry::same_model(&listed.id, model)))
        .map(|listed| listed.metadata.clone())
        .unwrap_or_default();
    let set = overrides.get(model).or_else(|| {
        overrides
            .iter()
            .find(|(id, _)| registry::same_model(id, model))
            .map(|(_, set)| set)
    });
    set.map(|set| set.values.clone())
        .unwrap_or_default()
        .or(&detected)
}

// Every model the connections list, with what each connection gave and what is set by hand kept apart, so the page can
// say which is which. A model with something set that no connection lists now is named as well, without a connection,
// because it could not be cleared otherwise.
pub async fn list(AxumState(st): AxumState<State>, caller: Caller) -> Response {
    if caller.role != "admin" {
        return error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only an admin can read the model metadata",
        );
    }
    let connections = match registry::all(&st).await {
        Ok(connections) => connections,
        Err(err) => return server_error(err),
    };
    let overrides = match overrides(&st).await {
        Ok(overrides) => overrides,
        Err(err) => return server_error(err),
    };
    let given = match given(&st).await {
        Ok(given) => given,
        Err(err) => return server_error(err),
    };
    let users = |model: &str| given.get(plain_name(model)).cloned().unwrap_or_default();
    // Told as a request reads it, where a name and its `:latest` are one model.
    let private: Vec<String> = overrides
        .iter()
        .filter(|(_, set)| set.private)
        .map(|(model, _)| model.clone())
        .collect();
    let mut models = Vec::new();
    for connection in &connections {
        for listed in connection.models.iter().flatten() {
            let set = overrides.get(&listed.id).cloned().unwrap_or_default();
            models.push(json!({
                "model": listed.id,
                "connection": connection.name,
                "detected": listed.metadata,
                "override": set.values,
                "disabled": set.disabled,
                "private": is_withheld(&private, &listed.id),
                "users": users(&listed.id),
            }));
        }
    }
    let mut unlisted: Vec<_> = overrides
        .iter()
        .filter(|(model, _)| {
            !connections
                .iter()
                .flat_map(|connection| connection.models.iter().flatten())
                .any(|listed| listed.id == **model)
        })
        .collect();
    unlisted.sort_by_key(|(model, _)| *model);
    for (model, set) in unlisted {
        models.push(json!({
            "model": model,
            "connection": null,
            "detected": {},
            "override": set.values,
            "disabled": set.disabled,
            "private": is_withheld(&private, model),
            "users": users(model),
        }));
    }
    Json(json!({ "models": models })).into_response()
}

// The levels OpenRouter's shape has words for. A client drops a level it does not know, so a typing mistake is
// refused here rather than stored and never offered.
const EFFORTS: [&str; 7] = ["none", "minimal", "low", "medium", "high", "xhigh", "max"];

#[derive(Deserialize)]
pub struct SetMetadata {
    pub model: String,
    pub context_length: Option<i64>,
    pub max_completion_tokens: Option<i64>,
    pub supported_efforts: Option<Vec<String>>,
}

// The three values are set together: one left out or null is no longer set by hand, and the detected value applies
// again. The model is named in the body, because an id can carry a slash.
pub async fn set(
    AxumState(st): AxumState<State>,
    caller: Caller,
    Json(body): Json<SetMetadata>,
) -> Response {
    if caller.role != "admin" {
        return error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only an admin can set the model metadata",
        );
    }
    let invalid = |message: &str| error(StatusCode::BAD_REQUEST, "invalid_request", message);
    let model = body.model.trim();
    if model.is_empty() {
        return invalid("model is required");
    }
    if [body.context_length, body.max_completion_tokens]
        .into_iter()
        .flatten()
        .any(|value| value < 1)
    {
        return invalid("context_length and max_completion_tokens must be positive");
    }
    let mut efforts: Vec<String> = Vec::new();
    for effort in body.supported_efforts.unwrap_or_default() {
        let effort = effort.trim().to_lowercase();
        if !EFFORTS.contains(&effort.as_str()) {
            return invalid(
                "supported_efforts may name none, minimal, low, medium, high, xhigh and max",
            );
        }
        if !efforts.contains(&effort) {
            efforts.push(effort);
        }
    }
    let efforts = (!efforts.is_empty()).then(|| json!(efforts).to_string());
    let written = sqlx::query(
        "INSERT INTO model_overrides (model, context_length, max_completion_tokens, supported_efforts) \
         VALUES (?, ?, ?, ?) ON CONFLICT (model) DO UPDATE SET context_length = excluded.context_length, \
         max_completion_tokens = excluded.max_completion_tokens, \
         supported_efforts = excluded.supported_efforts",
    )
    .bind(model)
    .bind(body.context_length)
    .bind(body.max_completion_tokens)
    .bind(efforts)
    .execute(&st.pool)
    .await;
    let cleared = match written {
        Ok(_) => sqlx::query(FORGET_EMPTY).execute(&st.pool).await,
        Err(err) => Err(err),
    };
    match cleared {
        Ok(_) => Json(json!({ "ok": true })).into_response(),
        Err(err) => server_error(err),
    }
}

#[derive(Deserialize)]
pub struct SetAccess {
    pub model: String,
    pub disabled: Option<bool>,
    pub private: Option<bool>,
}

// Turns a model off or on and makes it private or public, each on its own: one left out stays as it is, and so do the
// values set by hand.
pub async fn set_access(
    AxumState(st): AxumState<State>,
    caller: Caller,
    Json(body): Json<SetAccess>,
) -> Response {
    if caller.role != "admin" {
        return error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only an admin can change who a model is offered to",
        );
    }
    let model = body.model.trim();
    if model.is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "model is required",
        );
    }
    match change_access(&st, model, body.disabled, body.private).await {
        Ok(()) => Json(json!({ "ok": true })).into_response(),
        Err(err) => server_error(err),
    }
}

// The accounts of models that are not private.
const FORGET_USERS: &str = "DELETE FROM model_access WHERE NOT EXISTS (SELECT 1 FROM model_overrides AS kept \
     WHERE kept.private = 1 AND kept.model IN (model_access.model, model_access.model || ':latest'))";

// The accounts a model was given to go when it is public, so making it private again starts with the admins alone
// rather than with a list nobody remembers. That has to hold when this stops partway or two admins change the model at
// once, so it is one transaction, and what an older version, which knows no accounts, left behind is dropped first.
async fn change_access(
    st: &State,
    model: &str,
    disabled: Option<bool>,
    private: Option<bool>,
) -> Result<(), sqlx::Error> {
    let mut tx = st.pool.begin().await?;
    sqlx::query(FORGET_USERS).execute(&mut *tx).await?;
    sqlx::query(
        "INSERT INTO model_overrides (model, disabled, private) VALUES (?1, COALESCE(?2, 0), COALESCE(?3, 0)) \
         ON CONFLICT (model) DO UPDATE SET disabled = COALESCE(?2, disabled), private = COALESCE(?3, private)",
    )
    .bind(model)
    .bind(disabled)
    .bind(private)
    .execute(&mut *tx)
    .await?;
    if private == Some(false) {
        // Either name keeps the model private, so making it public clears the other one too.
        sqlx::query("UPDATE model_overrides SET private = 0 WHERE model IN (?1, ?1 || ':latest')")
            .bind(plain_name(model))
            .execute(&mut *tx)
            .await?;
        sqlx::query(FORGET_USERS).execute(&mut *tx).await?;
    }
    sqlx::query(FORGET_EMPTY).execute(&mut *tx).await?;
    tx.commit().await
}

#[derive(Deserialize)]
pub struct SetUsers {
    pub model: String,
    pub users: Vec<i64>,
}

// Gives a private model to exactly these accounts besides the admins: one left out loses it.
pub async fn set_users(
    AxumState(st): AxumState<State>,
    caller: Caller,
    Json(body): Json<SetUsers>,
) -> Response {
    if caller.role != "admin" {
        return error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "only an admin can change who may use a model",
        );
    }
    let model = plain_name(body.model.trim());
    if model.is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "model is required",
        );
    }
    let mut users = body.users;
    users.sort_unstable();
    users.dedup();
    match replace_users(&st, model, &users).await {
        Ok(None) => Json(json!({ "ok": true })).into_response(),
        Ok(Some(refusal)) => refusal,
        Err(err) => server_error(err),
    }
}

// All of the list or none of it: what is refused halfway leaves the accounts as they were, because the transaction is
// dropped. It starts with the write, so the model cannot be made public between the check and the end.
async fn replace_users(
    st: &State,
    model: &str,
    users: &[i64],
) -> Result<Option<Response>, sqlx::Error> {
    let mut tx = st.pool.begin().await?;
    sqlx::query("DELETE FROM model_access WHERE model = ?")
        .bind(model)
        .execute(&mut *tx)
        .await?;
    let private = sqlx::query(
        "SELECT 1 FROM model_overrides WHERE private = 1 AND model IN (?1, ?1 || ':latest')",
    )
    .bind(model)
    .fetch_optional(&mut *tx)
    .await?;
    if private.is_none() {
        return Ok(Some(error(
            StatusCode::CONFLICT,
            "conflict",
            "the model is not private, so every account can use it",
        )));
    }
    for user in users {
        let given = sqlx::query(
            "INSERT INTO model_access (user_id, model) SELECT id, ?2 FROM users WHERE id = ?1",
        )
        .bind(user)
        .bind(model)
        .execute(&mut *tx)
        .await?;
        if given.rows_affected() == 0 {
            return Ok(Some(error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                format!("no account with the id {user}"),
            )));
        }
    }
    tx.commit().await?;
    Ok(None)
}

// A row that no longer says anything about its model is removed, so a model an admin went back on is one nothing was
// ever set for.
const FORGET_EMPTY: &str = "DELETE FROM model_overrides WHERE context_length IS NULL \
     AND max_completion_tokens IS NULL AND supported_efforts IS NULL AND disabled = 0 AND private = 0";
