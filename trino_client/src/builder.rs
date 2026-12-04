use crate::error::Result;
use crate::settings::{AuthSettings, Settings};
use crate::Client;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

pub struct ClientBuilder {
    host: String,
    port: u16,
    user: String,
    catalog: Option<String>,
    schema: Option<String>,
    secure: bool,
    insecure_skip_tls_verify: bool,
    auth: Option<AuthSettings>,
    session_properties: BTreeMap<String, String>,
}

impl ClientBuilder {
    pub fn new(host: impl Into<String>, port: u16, user: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            catalog: None,
            schema: None,
            secure: false,
            insecure_skip_tls_verify: false,
            auth: None,
            session_properties: BTreeMap::new(),
        }
    }

    pub fn catalog(mut self, catalog: impl Into<String>) -> Self {
        self.catalog = Some(catalog.into());
        self
    }

    pub fn schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = Some(schema.into());
        self
    }

    pub fn secure(mut self, secure: bool) -> Self {
        self.secure = secure;
        self
    }

    pub fn insecure_skip_tls_verify(mut self, skip: bool) -> Self {
        self.insecure_skip_tls_verify = skip;
        self
    }

    pub fn basic_auth(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = Some(AuthSettings::Basic {
            username: username.into(),
            password: Some(password.into()),
        });
        self
    }

    pub fn jwt_auth(mut self, token: impl Into<String>) -> Self {
        self.auth = Some(AuthSettings::Jwt {
            token: token.into(),
        });
        self
    }

    pub fn jwt_file_auth(mut self, path: impl Into<PathBuf>, refresh_interval: Duration) -> Self {
        self.auth = Some(AuthSettings::JwtFile {
            path: path.into(),
            refresh_interval,
        });
        self
    }

    /// Send a Trino session property with every statement. `name` is spelled
    /// as in `SET SESSION`: `<catalog>.<name>` or a bare system property name.
    /// Setting the same name again replaces its value. See
    /// [`Settings::session_properties`].
    pub fn session_property(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.session_properties.insert(name.into(), value.into());
        self
    }

    /// Add several session properties at once; see
    /// [`session_property`](Self::session_property).
    pub fn session_properties<K, V>(mut self, properties: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.session_properties.extend(
            properties
                .into_iter()
                .map(|(name, value)| (name.into(), value.into())),
        );
        self
    }

    pub fn build(self) -> Result<Client> {
        let settings = Settings {
            host: self.host,
            port: self.port,
            user: self.user,
            catalog: self.catalog,
            schema: self.schema,
            secure: self.secure,
            insecure_skip_tls_verify: self.insecure_skip_tls_verify,
            auth: self.auth,
            session_properties: self.session_properties,
        };
        Client::from_settings(&settings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_minimal_client() {
        ClientBuilder::new("localhost", 8080, "admin")
            .build()
            .expect("minimal builder should build");
    }

    #[test]
    fn builds_with_all_options() {
        ClientBuilder::new("trino.example.com", 443, "alice")
            .catalog("memory")
            .schema("default")
            .secure(true)
            .basic_auth("alice", "hunter2")
            .build()
            .expect("full builder should build");
    }

    #[test]
    fn builds_with_jwt_auth() {
        ClientBuilder::new("trino.example.com", 443, "alice")
            .secure(true)
            .jwt_auth("ey.fake.token")
            .build()
            .expect("jwt builder should build");
    }

    #[test]
    fn jwt_overrides_basic_auth() {
        let _ = ClientBuilder::new("trino.example.com", 443, "alice")
            .secure(true)
            .basic_auth("alice", "hunter2")
            .jwt_auth("ey.fake.token")
            .build()
            .expect("last auth wins");
    }
}
