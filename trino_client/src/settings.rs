use serde::de::{self, Deserializer, MapAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Settings {
    pub host: String,
    pub port: u16,
    pub user: String,
    #[serde(default)]
    pub catalog: Option<String>,
    #[serde(default)]
    pub schema: Option<String>,
    /// Use HTTPS for the connection. Required by the upstream client when
    /// `auth` is set unless the server is on the same host.
    #[serde(default)]
    pub secure: bool,
    /// Skip TLS certificate verification. For local development only.
    #[serde(default)]
    pub insecure_skip_tls_verify: bool,
    /// Authentication credentials. None means anonymous.
    #[serde(default)]
    pub auth: Option<AuthSettings>,
    /// Trino session properties sent as `X-Trino-Session` headers on every
    /// statement this client runs, and kept across JWT-file refreshes.
    ///
    /// Names are spelled exactly as in `SET SESSION`: `<catalog>.<name>` for a
    /// catalog property (e.g. `network.parquet_writer_row_group_max_row_count`)
    /// and a bare name for a system property (e.g. `query_max_run_time`).
    /// Values are the property's value as text, without SQL quoting. In TOML a
    /// dotted name must be quoted so it stays a single key:
    ///
    /// ```toml
    /// [trino.session_properties]
    /// "network.parquet_writer_row_group_max_row_count" = "100000"
    /// ```
    ///
    /// From the environment (`config`'s `Environment` with a `__` separator),
    /// where a name can't hold a dot, each `__` becomes one level of nesting
    /// and nested levels are joined back with `.`:
    /// `<PREFIX>__TRINO__SESSION_PROPERTIES__NETWORK__PARQUET_WRITER_ROW_GROUP_MAX_ROW_COUNT=100000`.
    /// See [`deserialize_session_properties`] for what is accepted.
    ///
    /// Unlike `SET SESSION`, these are fixed for the life of the client and
    /// are never shared with clients built from other settings. Empty by
    /// default, in which case no `X-Trino-Session` header is sent.
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "deserialize_session_properties"
    )]
    pub session_properties: BTreeMap<String, String>,
}

/// Deserialize a session-property map, for
/// [`Settings::session_properties`] and for other crates' settings that hold
/// one: `#[serde(default, deserialize_with =
/// "trino_client::settings::deserialize_session_properties")]`.
///
/// Accepts a map whose values are either scalars or maps of the same shape.
/// A nested map's keys are joined to their parent's with `.`, so
/// `{"network": {"parquet_writer_row_group_max_row_count": 100000}}` and
/// `{"network.parquet_writer_row_group_max_row_count": "100000"}` both give
/// `network.parquet_writer_row_group_max_row_count = "100000"`. The nested
/// form is what `config` builds from environment variables, which can't hold
/// a dot; the flat form is a quoted dotted key in TOML or JSON.
///
/// Numbers and bools become their text, since `config`'s `try_parsing` turns
/// `"100000"` into a number. A float goes through Rust's formatting, so
/// `"1.0"` read as a float arrives as `"1"`. Sequences and nulls are rejected,
/// and so is a name given twice (once flat, once nested), since nothing says
/// which should win.
pub fn deserialize_session_properties<'de, D>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    let tree = BTreeMap::<String, PropertyNode>::deserialize(deserializer)?;
    let mut properties = BTreeMap::new();
    flatten_properties(None, tree, &mut properties).map_err(de::Error::custom)?;
    Ok(properties)
}

/// One value in a session-property map: a property's value, or a further
/// level of its name.
enum PropertyNode {
    Value(String),
    Nested(BTreeMap<String, PropertyNode>),
}

impl<'de> Deserialize<'de> for PropertyNode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct NodeVisitor;

        impl<'de> Visitor<'de> for NodeVisitor {
            type Value = PropertyNode;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str(
                    "a session property value (a string, number or bool) \
                     or a map of session properties nested under a name prefix",
                )
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<PropertyNode, E> {
                Ok(PropertyNode::Value(v.to_owned()))
            }

            fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<PropertyNode, E> {
                Ok(PropertyNode::Value(v))
            }

            fn visit_bool<E: de::Error>(self, v: bool) -> std::result::Result<PropertyNode, E> {
                Ok(PropertyNode::Value(v.to_string()))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<PropertyNode, E> {
                Ok(PropertyNode::Value(v.to_string()))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<PropertyNode, E> {
                Ok(PropertyNode::Value(v.to_string()))
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<PropertyNode, E> {
                Ok(PropertyNode::Value(v.to_string()))
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<PropertyNode, A::Error> {
                let mut nested = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, PropertyNode>()? {
                    nested.insert(key, value);
                }
                Ok(PropertyNode::Nested(nested))
            }
        }

        deserializer.deserialize_any(NodeVisitor)
    }
}

fn flatten_properties(
    prefix: Option<&str>,
    tree: BTreeMap<String, PropertyNode>,
    out: &mut BTreeMap<String, String>,
) -> std::result::Result<(), String> {
    for (key, node) in tree {
        let name = match prefix {
            Some(prefix) => format!("{prefix}.{key}"),
            None => key,
        };
        match node {
            PropertyNode::Value(value) => {
                if out.insert(name.clone(), value).is_some() {
                    return Err(format!(
                        "session property `{name}` is given twice, once as a dotted name \
                         and once nested; give it one way"
                    ));
                }
            }
            PropertyNode::Nested(nested) => flatten_properties(Some(&name), nested, out)?,
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthSettings {
    Basic {
        username: String,
        // Secret: never serialize (settings are logged as JSON at startup).
        #[serde(default, skip_serializing)]
        password: Option<String>,
    },
    Jwt {
        // Secret: never serialize (settings are logged as JSON at startup).
        #[serde(skip_serializing)]
        token: String,
    },
    JwtFile {
        path: PathBuf,
        #[serde(with = "humantime_serde", default = "default_jwt_refresh_interval")]
        refresh_interval: Duration,
    },
}

fn default_jwt_refresh_interval() -> Duration {
    Duration::from_secs(60)
}

impl Settings {
    /// Resolve the JWT token to send with requests.
    ///
    /// - `Jwt { token }`: returns the literal token.
    /// - `JwtFile { path, .. }`: reads the file, trims whitespace, and returns
    ///   `None` if the resulting string is empty.
    /// - `Basic` or `None`: returns `None`.
    pub fn resolve_jwt_token(&self) -> std::io::Result<Option<String>> {
        match &self.auth {
            Some(AuthSettings::Jwt { token }) => Ok(Some(token.clone())),
            Some(AuthSettings::JwtFile { path, .. }) => {
                let token = std::fs::read_to_string(path)?;
                let token = token.trim().to_owned();
                if token.is_empty() {
                    tracing::warn!(path = %path.display(), "jwt token file is empty");
                    Ok(None)
                } else {
                    tracing::info!(path = %path.display(), "jwt token loaded");
                    Ok(Some(token))
                }
            }
            _ => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;

    fn write_token_file(contents: &str) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(contents.as_bytes()).unwrap();
        f.flush().unwrap();
        f
    }

    fn settings_with_auth(auth: Option<AuthSettings>) -> Settings {
        Settings {
            host: "localhost".into(),
            port: 8080,
            user: "alice".into(),
            catalog: None,
            schema: None,
            secure: false,
            insecure_skip_tls_verify: false,
            auth,
            session_properties: BTreeMap::new(),
        }
    }

    #[test]
    fn deserializes_minimal_settings() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 8080,
            "user": "alice",
        }))
        .unwrap();
        assert_eq!(s.host, "trino.example.com");
        assert_eq!(s.port, 8080);
        assert_eq!(s.user, "alice");
        assert!(s.catalog.is_none());
        assert!(s.auth.is_none());
        assert!(!s.secure);
    }

    #[test]
    fn deserializes_basic_auth() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 443,
            "user": "alice",
            "secure": true,
            "auth": { "type": "basic", "username": "alice", "password": "hunter2" },
        }))
        .unwrap();
        assert!(s.secure);
        match s.auth.unwrap() {
            AuthSettings::Basic { username, password } => {
                assert_eq!(username, "alice");
                assert_eq!(password.as_deref(), Some("hunter2"));
            }
            _ => panic!("expected basic auth"),
        }
    }

    #[test]
    fn deserializes_basic_auth_without_password() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 443,
            "user": "alice",
            "secure": true,
            "auth": { "type": "basic", "username": "alice" },
        }))
        .unwrap();
        match s.auth.unwrap() {
            AuthSettings::Basic { username, password } => {
                assert_eq!(username, "alice");
                assert!(password.is_none());
            }
            _ => panic!("expected basic auth"),
        }
    }

    #[test]
    fn deserializes_jwt_auth() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 443,
            "user": "alice",
            "secure": true,
            "auth": { "type": "jwt", "token": "ey.fake.token" },
        }))
        .unwrap();
        match s.auth.unwrap() {
            AuthSettings::Jwt { token } => assert_eq!(token, "ey.fake.token"),
            _ => panic!("expected jwt auth"),
        }
    }

    #[test]
    fn deserializes_jwt_file_auth_default_interval() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 443,
            "user": "alice",
            "secure": true,
            "auth": { "type": "jwt_file", "path": "/var/run/trino.jwt" },
        }))
        .unwrap();
        match s.auth.unwrap() {
            AuthSettings::JwtFile {
                path,
                refresh_interval,
            } => {
                assert_eq!(path, PathBuf::from("/var/run/trino.jwt"));
                assert_eq!(refresh_interval, Duration::from_secs(60));
            }
            _ => panic!("expected jwt_file auth"),
        }
    }

    #[test]
    fn deserializes_jwt_file_auth_custom_interval() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 443,
            "user": "alice",
            "secure": true,
            "auth": {
                "type": "jwt_file",
                "path": "/var/run/trino.jwt",
                "refresh_interval": "30s",
            },
        }))
        .unwrap();
        match s.auth.unwrap() {
            AuthSettings::JwtFile {
                refresh_interval, ..
            } => {
                assert_eq!(refresh_interval, Duration::from_secs(30));
            }
            _ => panic!("expected jwt_file auth"),
        }
    }

    #[test]
    fn deserializes_tls_options() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 443,
            "user": "alice",
            "secure": true,
            "insecure_skip_tls_verify": false,
        }))
        .unwrap();
        assert!(s.secure);
        assert!(!s.insecure_skip_tls_verify);
    }

    #[test]
    fn session_properties_default_to_empty_and_are_not_serialized() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 8080,
            "user": "alice",
        }))
        .unwrap();
        assert!(s.session_properties.is_empty());
        let out = serde_json::to_value(&s).unwrap();
        assert!(out.get("session_properties").is_none());
    }

    #[test]
    fn deserializes_session_properties_from_json() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 8080,
            "user": "alice",
            "session_properties": {
                "network.parquet_writer_row_group_max_row_count": "100000",
                "query_max_run_time": "2h",
            },
        }))
        .unwrap();
        assert_eq!(
            s.session_properties,
            BTreeMap::from([
                (
                    "network.parquet_writer_row_group_max_row_count".to_owned(),
                    "100000".to_owned()
                ),
                ("query_max_run_time".to_owned(), "2h".to_owned()),
            ])
        );
        let out = serde_json::to_value(&s).unwrap();
        assert_eq!(
            out["session_properties"]["network.parquet_writer_row_group_max_row_count"],
            "100000"
        );
    }

    fn from_toml(toml: &str) -> Settings {
        config::Config::builder()
            .add_source(config::File::from_str(toml, config::FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap()
    }

    #[test]
    fn deserializes_session_properties_from_toml() {
        let without = from_toml(
            r#"
            host = "trino.example.com"
            port = 8080
            user = "alice"
            "#,
        );
        assert!(without.session_properties.is_empty());

        let with = from_toml(
            r#"
            host = "trino.example.com"
            port = 8080
            user = "alice"

            [session_properties]
            "network.parquet_writer_row_group_max_row_count" = "100000"
            query_max_run_time = "2h"
            "#,
        );
        assert_eq!(
            with.session_properties,
            BTreeMap::from([
                (
                    "network.parquet_writer_row_group_max_row_count".to_owned(),
                    "100000".to_owned()
                ),
                ("query_max_run_time".to_owned(), "2h".to_owned()),
            ])
        );
    }

    #[test]
    fn nested_session_properties_flatten_with_dots() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 8080,
            "user": "alice",
            "session_properties": {
                "network": { "parquet_writer_row_group_max_row_count": 100000 },
                "deep": { "er": { "name": "x" } },
                "flat.dotted_name": "kept",
                "task_min_writer_count": "1",
            },
        }))
        .unwrap();
        assert_eq!(
            s.session_properties,
            BTreeMap::from([
                ("deep.er.name".to_owned(), "x".to_owned()),
                ("flat.dotted_name".to_owned(), "kept".to_owned()),
                (
                    "network.parquet_writer_row_group_max_row_count".to_owned(),
                    "100000".to_owned()
                ),
                ("task_min_writer_count".to_owned(), "1".to_owned()),
            ])
        );
    }

    #[test]
    fn session_property_scalars_become_text() {
        let s: Settings = serde_json::from_value(json!({
            "host": "trino.example.com",
            "port": 8080,
            "user": "alice",
            "session_properties": {
                "count": 100000,
                "negative": -3,
                "ratio": 0.5,
                "enabled": true,
            },
        }))
        .unwrap();
        assert_eq!(
            s.session_properties,
            BTreeMap::from([
                ("count".to_owned(), "100000".to_owned()),
                ("enabled".to_owned(), "true".to_owned()),
                ("negative".to_owned(), "-3".to_owned()),
                ("ratio".to_owned(), "0.5".to_owned()),
            ])
        );
    }

    #[test]
    fn session_properties_reject_sequences_nulls_and_duplicates() {
        for (props, expected) in [
            (json!({ "a": [1, 2] }), "a session property value"),
            (json!({ "a": null }), "a session property value"),
            (json!({ "a": { "b": [] } }), "a session property value"),
            (
                json!({ "n.x": "1", "n": { "x": "2" } }),
                "`n.x` is given twice",
            ),
        ] {
            let err = serde_json::from_value::<Settings>(json!({
                "host": "trino.example.com",
                "port": 8080,
                "user": "alice",
                "session_properties": props,
            }))
            .expect_err("should be rejected")
            .to_string();
            assert!(err.contains(expected), "{props}: {err}");
        }
    }

    #[test]
    fn deserializes_session_properties_from_environment() {
        let env = std::collections::HashMap::from([
            (
                "APP__TRINO__HOST".to_owned(),
                "trino.example.com".to_owned(),
            ),
            ("APP__TRINO__PORT".to_owned(), "8080".to_owned()),
            ("APP__TRINO__USER".to_owned(), "alice".to_owned()),
            (
                "APP__TRINO__SESSION_PROPERTIES__NETWORK__PARQUET_WRITER_ROW_GROUP_MAX_ROW_COUNT"
                    .to_owned(),
                "100000".to_owned(),
            ),
            (
                "APP__TRINO__SESSION_PROPERTIES__QUERY_MAX_RUN_TIME".to_owned(),
                "2h".to_owned(),
            ),
        ]);

        #[derive(Deserialize)]
        struct AppSettings {
            trino: Settings,
        }
        let app: AppSettings = config::Config::builder()
            .add_source(
                config::Environment::with_prefix("APP")
                    .separator("__")
                    .try_parsing(true)
                    .source(Some(env)),
            )
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();
        assert_eq!(
            app.trino.session_properties,
            BTreeMap::from([
                (
                    "network.parquet_writer_row_group_max_row_count".to_owned(),
                    "100000".to_owned()
                ),
                ("query_max_run_time".to_owned(), "2h".to_owned()),
            ])
        );
    }

    #[test]
    fn resolve_jwt_no_auth_returns_none() {
        let s = settings_with_auth(None);
        assert_eq!(s.resolve_jwt_token().unwrap(), None);
    }

    #[test]
    fn resolve_jwt_basic_returns_none() {
        let s = settings_with_auth(Some(AuthSettings::Basic {
            username: "alice".into(),
            password: Some("hunter2".into()),
        }));
        assert_eq!(s.resolve_jwt_token().unwrap(), None);
    }

    #[test]
    fn resolve_jwt_static_returns_token() {
        let s = settings_with_auth(Some(AuthSettings::Jwt {
            token: "ey.static".into(),
        }));
        assert_eq!(s.resolve_jwt_token().unwrap(), Some("ey.static".into()));
    }

    #[test]
    fn resolve_jwt_file_returns_token() {
        let f = write_token_file("my-secret-token");
        let s = settings_with_auth(Some(AuthSettings::JwtFile {
            path: f.path().to_path_buf(),
            refresh_interval: Duration::from_secs(60),
        }));
        assert_eq!(
            s.resolve_jwt_token().unwrap(),
            Some("my-secret-token".into())
        );
    }

    #[test]
    fn resolve_jwt_file_trims_whitespace() {
        let f = write_token_file("  my-secret-token\n");
        let s = settings_with_auth(Some(AuthSettings::JwtFile {
            path: f.path().to_path_buf(),
            refresh_interval: Duration::from_secs(60),
        }));
        assert_eq!(
            s.resolve_jwt_token().unwrap(),
            Some("my-secret-token".into())
        );
    }

    #[test]
    fn resolve_jwt_file_empty_returns_none() {
        let f = write_token_file("");
        let s = settings_with_auth(Some(AuthSettings::JwtFile {
            path: f.path().to_path_buf(),
            refresh_interval: Duration::from_secs(60),
        }));
        assert_eq!(s.resolve_jwt_token().unwrap(), None);
    }

    #[test]
    fn resolve_jwt_file_whitespace_only_returns_none() {
        let f = write_token_file("   \n\t  ");
        let s = settings_with_auth(Some(AuthSettings::JwtFile {
            path: f.path().to_path_buf(),
            refresh_interval: Duration::from_secs(60),
        }));
        assert_eq!(s.resolve_jwt_token().unwrap(), None);
    }

    #[test]
    fn resolve_jwt_file_missing_returns_err() {
        let s = settings_with_auth(Some(AuthSettings::JwtFile {
            path: PathBuf::from("/nonexistent/path/to/token.jwt"),
            refresh_interval: Duration::from_secs(60),
        }));
        assert!(s.resolve_jwt_token().is_err());
    }
}
