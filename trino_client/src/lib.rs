pub use trino_rust_client;
pub use trino_rust_client::Trino as TrinoFromRow;

mod builder;
mod error;
mod jwt_watcher;
pub mod settings;
mod statement;

pub use builder::ClientBuilder;
pub use error::{Error, Result};
pub use settings::{AuthSettings, Settings};
pub use statement::{Param, Statement, TypedStatement};

pub use jwt_watcher::JwtWatcherError;

use futures::{Stream, StreamExt};
use jwt_watcher::JwtWatcher;
use notify::PollWatcher;
use std::sync::Arc;
use tokio::sync::watch;
use trino_rust_client::auth::Auth;
use trino_rust_client::ClientBuilder as UpstreamClientBuilder;

type TrinoClient = Arc<trino_rust_client::Client>;
type TrinoClientSender = watch::Sender<TrinoClient>;
type TrinoClientReceiver = watch::Receiver<TrinoClient>;
type TrinoClientSendError = watch::error::SendError<TrinoClient>;

pub trait SqlStatement {
    fn to_statement(&self) -> Statement;
}

impl<T: SqlStatement + ?Sized> SqlStatement for &T {
    fn to_statement(&self) -> Statement {
        (*self).to_statement()
    }
}

pub trait SqlQuery: SqlStatement {
    type Row;
}

impl<T: SqlQuery + ?Sized> SqlQuery for &T {
    type Row = T::Row;
}

#[derive(Clone)]
pub struct Client {
    inner: Arc<ClientInner>,
}

struct ClientInner {
    // Declared first so it drops first: dropping the `PollWatcher` signals its
    // internal polling thread to stop *before* the watch::Receiver disappears,
    // minimizing the race where a tick observes a closed channel.
    _watcher: Option<PollWatcher>,
    inner_rx: TrinoClientReceiver,
}

impl Client {
    /// Build a client from settings. If `settings.auth` is
    /// [`AuthSettings::JwtFile`], a background `notify::PollWatcher` is started
    /// that watches the token file and swaps the inner Trino client each time
    /// the file changes. The watcher's polling thread stops automatically when
    /// the last clone of the returned `Client` is dropped.
    ///
    /// This is a fully synchronous constructor — it does not require a tokio
    /// runtime to be active.
    pub fn from_settings(settings: &Settings) -> Result<Self> {
        let token = settings.resolve_jwt_token()?;
        let initial = build_inner_client(settings, token.as_deref())?;
        let (updater, inner_rx) = watch::channel(initial);

        let watcher = match &settings.auth {
            Some(AuthSettings::JwtFile {
                path,
                refresh_interval,
            }) => Some(JwtWatcher::new(settings.clone(), updater)?.start(path, *refresh_interval)?),
            _ => None,
        };

        Ok(Self {
            inner: Arc::new(ClientInner {
                _watcher: watcher,
                inner_rx,
            }),
        })
    }

    /// Wrap an already-constructed upstream client. No JWT watcher is started,
    /// so the returned client never refreshes its auth. Useful for tests (e.g.
    /// the iceberg test harness, which hands out a configured upstream client)
    /// and for callers that build the client themselves.
    pub fn from_client(client: trino_rust_client::Client) -> Self {
        // Mirrors the non-`JwtFile` path of `from_settings`: the sender is
        // dropped immediately and the receiver retains the initial value.
        let (_updater, inner_rx) = watch::channel(Arc::new(client));
        Self {
            inner: Arc::new(ClientInner {
                _watcher: None,
                inner_rx,
            }),
        }
    }

    /// Returns the current inner client. JWT refreshes swap the value behind
    /// this `Arc`, so callers should call `inner()` per request rather than
    /// caching the returned `Arc` long-term.
    fn inner(&self) -> TrinoClient {
        self.inner.inner_rx.borrow().clone()
    }

    pub async fn execute<S: SqlStatement>(&self, sql_statement: S) -> Result<()> {
        self.execute_raw(sql_statement.to_statement().render()?)
            .await
    }

    pub async fn get_all<S: SqlQuery>(&self, sql_query: S) -> Result<Vec<S::Row>>
    where
        S::Row: trino_rust_client::Trino + 'static,
        for<'de> S::Row: serde::Deserialize<'de> + serde::Serialize,
    {
        self.get_all_raw(sql_query.to_statement().render()?).await
    }

    pub async fn execute_raw(&self, sql: impl Into<String>) -> Result<()> {
        self.inner().execute(sql.into()).await?;
        Ok(())
    }

    pub async fn get_all_raw<T>(&self, sql: impl Into<String>) -> Result<Vec<T>>
    where
        T: trino_rust_client::Trino + 'static,
        for<'de> T: serde::Deserialize<'de> + serde::Serialize,
    {
        match self.inner().get_all::<T>(sql.into()).await {
            Ok(ds) => Ok(ds.into_vec()),
            Err(e) => Err(e.into()),
        }
    }

    /// Stream a query's rows in batches of `size`, letting the upstream client page
    /// the result set. Prefer this to [`get_all`](Self::get_all) for anything
    /// unbounded — `get_all` buffers the whole result in memory.
    ///
    /// The final batch is short rather than padded, and a query matching no rows
    /// yields no batches at all. An error surfaces as a single `Err` item, after
    /// which the stream ends. Dropping the stream early cancels the query
    /// server-side.
    ///
    /// Unlike the one-shot methods this pins the inner client — and so the JWT it
    /// was built with — for the life of the stream, instead of picking up a refresh
    /// per request. Queries expected to outlive a token refresh should be split
    /// across several calls.
    pub fn chunks<S: SqlQuery>(
        &self,
        sql_query: S,
        size: usize,
    ) -> impl Stream<Item = Result<Vec<S::Row>>> + Send
    where
        S::Row: trino_rust_client::Trino + Send + 'static,
        for<'de> S::Row: serde::Deserialize<'de> + serde::Serialize,
    {
        self.chunks_raw(sql_query.to_statement().render(), size)
    }

    /// [`chunks`](Self::chunks) over an already-rendered statement.
    ///
    /// Takes the render `Result` rather than a `String` so a failed render surfaces
    /// as the stream's first item, which keeps this neither `async` nor fallible to
    /// call.
    pub fn chunks_raw<T>(
        &self,
        sql: Result<String>,
        size: usize,
    ) -> impl Stream<Item = Result<Vec<T>>> + Send
    where
        T: trino_rust_client::Trino + Send + 'static,
        for<'de> T: serde::Deserialize<'de> + serde::Serialize,
    {
        // Moved into the generator, which keeps it alive as long as the `RowStream`
        // borrowing it. A stream returned any other way would have to borrow this
        // local `Arc`, which is self-referential and will not compile.
        let client = self.inner();
        let size = size.max(1);

        async_stream::try_stream! {
            let mut rows = client.stream::<T>(sql?).await?;
            let mut batch = Vec::with_capacity(size);
            while let Some(row) = rows.next().await {
                batch.push(row?);
                if batch.len() == size {
                    yield std::mem::replace(&mut batch, Vec::with_capacity(size));
                }
            }
            if !batch.is_empty() {
                yield batch;
            }
        }
    }
}

pub(crate) fn build_inner_client(
    settings: &Settings,
    jwt_override: Option<&str>,
) -> std::result::Result<TrinoClient, trino_rust_client::error::Error> {
    let mut builder = UpstreamClientBuilder::new(&settings.user, &settings.host)
        .port(settings.port)
        .secure(settings.secure);

    if let Some(catalog) = &settings.catalog {
        builder = builder.catalog(catalog);
    }
    if let Some(schema) = &settings.schema {
        builder = builder.schema(schema);
    }
    if settings.insecure_skip_tls_verify {
        builder = builder.no_verify(true);
    }
    if !settings.session_properties.is_empty() {
        // Each becomes its own `X-Trino-Session: name=value` header. These live
        // in this inner client's session only, and the JWT watcher rebuilds
        // through this same function, so a refresh keeps them.
        builder = builder.properties(
            settings
                .session_properties
                .iter()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
        );
    }
    // The compose/CI Trino is plain HTTP; let this crate's unit tests exercise
    // JWT auth against it. Never relaxed outside this crate's own tests.
    #[cfg(test)]
    {
        builder = builder.auth_http_insecure(true);
    }
    match &settings.auth {
        Some(AuthSettings::Basic { username, password }) => {
            builder = builder.auth(Auth::Basic(username.clone(), password.clone()));
        }
        Some(AuthSettings::Jwt { token }) => {
            builder = builder.auth(Auth::Jwt(token.clone()));
        }
        Some(AuthSettings::JwtFile { .. }) => {
            if let Some(token) = jwt_override {
                builder = builder.auth(Auth::Jwt(token.to_owned()));
            }
        }
        None => {}
    }

    let inner = builder.build()?;
    Ok(Arc::new(inner))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::Duration;

    // Kept out of `tests` so the derive doesn't pick up this crate's own
    // `Result` and `Error` from `use super::*`.
    mod row {
        use crate::TrinoFromRow;

        /// One row of `SHOW SESSION`.
        #[derive(Debug, TrinoFromRow, serde::Deserialize, serde::Serialize)]
        pub struct SessionRow {
            pub name: String,
            pub value: String,
            pub default: String,
            pub ty: String,
            pub description: String,
        }
    }
    use row::SessionRow;

    async fn query_max_run_time(client: &Client) -> String {
        let rows: Vec<SessionRow> = client
            .get_all_raw("SHOW SESSION LIKE 'query_max_run_time'")
            .await
            .expect("SHOW SESSION");
        rows.into_iter()
            .find(|row| row.name == "query_max_run_time")
            .expect("query_max_run_time row")
            .value
    }

    /// Runs against the compose/CI Trino like `tests/integration.rs` does, but
    /// lives here because only this crate's own tests may send a JWT over plain
    /// HTTP (see `build_inner_client`). That Trino has no authentication
    /// configured, so it ignores the bearer token; what this checks is that the
    /// client the watcher rebuilds still carries the session properties.
    #[tokio::test]
    async fn jwt_file_refresh_keeps_session_properties() {
        let token_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(token_file.path(), "initial-token").unwrap();

        let settings = Settings {
            host: std::env::var("TRINO_HOST").unwrap_or_else(|_| "localhost".into()),
            port: std::env::var("TRINO_PORT")
                .ok()
                .and_then(|port| port.parse().ok())
                .unwrap_or(8080),
            user: "admin".into(),
            catalog: None,
            schema: None,
            secure: false,
            insecure_skip_tls_verify: false,
            auth: Some(AuthSettings::JwtFile {
                path: PathBuf::from(token_file.path()),
                refresh_interval: Duration::from_millis(50),
            }),
            session_properties: [("query_max_run_time".to_owned(), "2h".to_owned())].into(),
        };
        let client = Client::from_settings(&settings).unwrap();
        assert_eq!(query_max_run_time(&client).await, "2h");

        // Rewrite the token and wait for the watcher to swap the inner client.
        let initial = client.inner();
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::fs::write(token_file.path(), "refreshed-token").unwrap();
        let mut swapped = false;
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if !Arc::ptr_eq(&initial, &client.inner()) {
                swapped = true;
                break;
            }
        }
        assert!(swapped, "watcher did not refresh the inner client");

        assert_eq!(query_max_run_time(&client).await, "2h");
    }
}
