//! Assumed-role credentials for `object_store`, which has no `sts:AssumeRole` of its own.

use crate::utils::aws_assume_role::{AssumeRoleConfig, assume_role_error, assume_role_provider};
use crate::utils::plugin_options::PluginOptions;
use async_trait::async_trait;
use aws_config::SdkConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_sdk_sqs::error::DisplayErrorContext;
use object_store::aws::AwsCredential;
use object_store::client::CredentialProvider;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime};
use streamling_plugin::PluginError;
use tracing::warn;

pub const DEFAULT_ROLE_SESSION_NAME: &str = "streamling-s3-sink";

/// A quarter of the one-hour session: uploads keep working through an STS outage this long.
const REFRESH_BEFORE_EXPIRY: Duration = Duration::from_secs(15 * 60);
/// Credentials this close to expiry could expire mid-request.
const EXPIRY_MARGIN: Duration = Duration::from_secs(30);
/// Also the shortest time between two STS calls while the cached credentials work.
const REFRESH_RETRY_INTERVAL: Duration = Duration::from_secs(30);
const STS_TIMEOUT: Duration = Duration::from_secs(30);
const TTL_WITHOUT_EXPIRY: Duration = Duration::from_secs(30 * 60);

/// The role to assume, if any. A role is assumed with the pipeline's own identity, so it
/// excludes static keys and anything that is not AWS S3.
pub fn assume_role_config(opts: &PluginOptions) -> Result<Option<AssumeRoleConfig>, PluginError> {
    let Some(role) = AssumeRoleConfig::from_options(opts, DEFAULT_ROLE_SESSION_NAME)? else {
        return Ok(None);
    };
    for key in ["access_key_id", "secret_access_key", "session_token"] {
        if opts.lookup_non_empty(key).is_some() {
            let from_env = opts.env_non_empty(key).map_or(String::new(), |_| {
                format!(
                    " ({} is set and applies to every s3_sink in the pipeline)",
                    opts.env_key(key)
                )
            });
            return Err(PluginError::Internal(format!(
                "s3_sink: role_arn cannot be combined with {key}{from_env}. The role is assumed \
                 with the pipeline's own AWS identity, so remove the static credentials"
            )));
        }
    }
    if opts.lookup_non_empty("endpoint").is_some() {
        return Err(PluginError::Internal(
            "s3_sink: role_arn cannot be combined with endpoint; a role works only with AWS S3"
                .to_string(),
        ));
    }
    if opts.get_parsed_or("allow_http", false).unwrap_or(false) {
        return Err(PluginError::Internal(
            "s3_sink: role_arn cannot be combined with allow_http".to_string(),
        ));
    }
    Ok(Some(role))
}

#[derive(Clone)]
struct Cached {
    credential: Arc<AwsCredential>,
    expires_at: SystemTime,
    retry_refresh_after: SystemTime,
}

impl Cached {
    fn new(credentials: &Credentials, now: SystemTime, retry_refresh_after: SystemTime) -> Self {
        Cached {
            credential: Arc::new(AwsCredential {
                key_id: credentials.access_key_id().to_string(),
                secret_key: credentials.secret_access_key().to_string(),
                token: credentials.session_token().map(str::to_string),
            }),
            expires_at: credentials.expiry().unwrap_or(now + TTL_WITHOUT_EXPIRY),
            retry_refresh_after,
        }
    }

    fn is_usable(&self, now: SystemTime) -> bool {
        now + EXPIRY_MARGIN < self.expires_at
    }

    fn needs_refresh(&self, now: SystemTime) -> bool {
        now + REFRESH_BEFORE_EXPIRY >= self.expires_at && now >= self.retry_refresh_after
    }
}

/// Caches the assumed credentials and refreshes them before they expire. A refresh that
/// fails while the cached credentials are still usable does not fail the upload.
pub struct AssumedRoleCredentials {
    provider: SharedCredentialsProvider,
    cached: RwLock<Cached>,
    refreshing: tokio::sync::Mutex<()>,
    failed_refreshes: AtomicU64,
}

impl std::fmt::Debug for AssumedRoleCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AssumedRoleCredentials")
            .finish_non_exhaustive()
    }
}

impl AssumedRoleCredentials {
    /// Assumes the role once, so a broken trust relationship fails startup, not the first batch.
    pub async fn assume(base: &SdkConfig, role: &AssumeRoleConfig) -> Result<Self, PluginError> {
        let provider = SharedCredentialsProvider::new(assume_role_provider(base, role).await);
        let initial = tokio::time::timeout(STS_TIMEOUT, provider.provide_credentials())
            .await
            .map_err(|_| {
                PluginError::Internal(format!(
                    "s3_sink: no answer from STS within {}s while assuming role '{}'",
                    STS_TIMEOUT.as_secs(),
                    role.role_arn
                ))
            })?
            .map_err(|e| assume_role_error("s3_sink", role, &e))?;
        Ok(Self::new(provider, &initial))
    }

    fn new(provider: SharedCredentialsProvider, initial: &Credentials) -> Self {
        let now = SystemTime::now();
        AssumedRoleCredentials {
            provider,
            cached: RwLock::new(Cached::new(initial, now, now)),
            refreshing: tokio::sync::Mutex::new(()),
            failed_refreshes: AtomicU64::new(0),
        }
    }

    fn cached(&self) -> Cached {
        self.cached
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn store(&self, cached: Cached) {
        *self
            .cached
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = cached;
    }

    async fn request(&self) -> Result<Credentials, String> {
        tokio::time::timeout(STS_TIMEOUT, self.provider.provide_credentials())
            .await
            .map_err(|_| format!("timed out after {}s", STS_TIMEOUT.as_secs()))?
            .map_err(|e| DisplayErrorContext(&e).to_string())
    }

    async fn refresh(&self) -> Result<Arc<AwsCredential>, String> {
        let credentials = self.request().await.inspect_err(|_| {
            self.failed_refreshes.fetch_add(1, Ordering::SeqCst);
        })?;
        let now = SystemTime::now();
        let cached = Cached::new(&credentials, now, now + REFRESH_RETRY_INTERVAL);
        let credential = cached.credential.clone();
        self.store(cached);
        Ok(credential)
    }
}

#[async_trait]
impl CredentialProvider for AssumedRoleCredentials {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        let now = SystemTime::now();
        let cached = self.cached();
        if !cached.needs_refresh(now) && cached.is_usable(now) {
            return Ok(cached.credential);
        }

        if cached.is_usable(now) {
            // One upload refreshes; the others keep using the cached credentials.
            let Ok(_guard) = self.refreshing.try_lock() else {
                return Ok(cached.credential);
            };
            let latest = self.cached();
            if !latest.needs_refresh(now) {
                return Ok(latest.credential);
            }
            return match self.refresh().await {
                Ok(credential) => Ok(credential),
                Err(error) => {
                    warn!(%error, "s3_sink: could not refresh the assumed-role credentials; will retry");
                    // The refresh may have taken long enough for the credentials to expire.
                    let failed_at = SystemTime::now();
                    self.store(Cached {
                        retry_refresh_after: failed_at + REFRESH_RETRY_INTERVAL,
                        ..latest.clone()
                    });
                    if latest.is_usable(failed_at) {
                        Ok(latest.credential)
                    } else {
                        Err(refresh_error(&error))
                    }
                }
            };
        }

        let failed_before = self.failed_refreshes.load(Ordering::SeqCst);
        let _guard = self.refreshing.lock().await;
        let latest = self.cached();
        if latest.is_usable(SystemTime::now()) {
            return Ok(latest.credential);
        }
        // Uploads that queued behind a failed refresh share its failure; a hanging STS would
        // otherwise hold each of them in turn.
        if self.failed_refreshes.load(Ordering::SeqCst) != failed_before {
            return Err(refresh_error("the refresh this upload waited for failed"));
        }
        self.refresh().await.map_err(|error| refresh_error(&error))
    }
}

/// `Generic` is the error the upload loop retries.
fn refresh_error(error: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: format!("could not refresh the assumed-role credentials: {error}").into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::aws_assume_role::test_support::{
        ASSUME_ROLE_DENIED, ASSUME_ROLE_OK, EXTERNAL_ID, ROLE, base_config, sts_events,
    };
    use aws_credential_types::provider::error::CredentialsError;
    use aws_credential_types::provider::future::ProvideCredentials as ProvideCredentialsFuture;
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    fn opts(pairs: &[(&str, &str)]) -> PluginOptions {
        PluginOptions::for_test("s3_sink", "STREAMLING__PLUGIN__S3_SINK_ROLE_TEST", pairs)
    }

    #[test]
    fn no_role_by_default() {
        let keys = [("access_key_id", "AKIA"), ("secret_access_key", "s")];
        assert_eq!(assume_role_config(&opts(&keys)).unwrap(), None);
    }

    #[test]
    fn role_gets_the_s3_session_name() {
        let role = assume_role_config(&opts(&[("role_arn", ROLE)]))
            .unwrap()
            .unwrap();
        assert_eq!(role.role_arn, ROLE);
        assert_eq!(role.session_name, DEFAULT_ROLE_SESSION_NAME);
    }

    #[test]
    fn role_excludes_static_credentials_and_custom_endpoints() {
        for (key, value) in [
            ("access_key_id", "AKIA"),
            ("secret_access_key", "s"),
            ("session_token", "t"),
            ("endpoint", "https://minio.example.com"),
            ("allow_http", "true"),
        ] {
            let err = assume_role_config(&opts(&[("role_arn", ROLE), (key, value)]))
                .expect_err(key)
                .to_string();
            assert!(err.contains(key), "{err}");
        }
        assert!(assume_role_config(&opts(&[("role_arn", ROLE), ("allow_http", "false")])).is_ok());
        assert!(assume_role_config(&opts(&[("role_arn", "not-an-arn")])).is_err());
    }

    fn credentials(key_id: &str, expires_in: Duration) -> Credentials {
        Credentials::new(
            key_id,
            "secret",
            Some("token".to_string()),
            Some(SystemTime::now() + expires_in),
            "test",
        )
    }

    /// Hands out scripted results; `gate` holds every call until it is notified.
    #[derive(Debug)]
    struct Scripted {
        results: Mutex<VecDeque<Result<Credentials, String>>>,
        calls: AtomicUsize,
        gate: Option<Arc<Notify>>,
    }

    #[derive(Debug)]
    struct SharedScripted(Arc<Scripted>);

    impl ProvideCredentials for SharedScripted {
        fn provide_credentials<'a>(&'a self) -> ProvideCredentialsFuture<'a>
        where
            Self: 'a,
        {
            ProvideCredentialsFuture::new(async move {
                self.0.calls.fetch_add(1, Ordering::SeqCst);
                if let Some(gate) = &self.0.gate {
                    gate.notified().await;
                }
                self.0
                    .results
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected credentials request")
                    .map_err(CredentialsError::provider_error)
            })
        }
    }

    fn provider(
        initial: Credentials,
        results: Vec<Result<Credentials, String>>,
        gate: Option<Arc<Notify>>,
    ) -> (Arc<AssumedRoleCredentials>, Arc<Scripted>) {
        let scripted = Arc::new(Scripted {
            results: Mutex::new(results.into()),
            calls: AtomicUsize::new(0),
            gate,
        });
        let shared = SharedCredentialsProvider::new(SharedScripted(scripted.clone()));
        (
            Arc::new(AssumedRoleCredentials::new(shared, &initial)),
            scripted,
        )
    }

    const HOUR: Duration = Duration::from_secs(3600);
    const IN_REFRESH_WINDOW: Duration = Duration::from_secs(120);
    const EXPIRED: Duration = Duration::from_secs(10);

    #[tokio::test]
    async fn fresh_credentials_come_from_the_cache() {
        let (credentials, scripted) = provider(credentials("FIRST", HOUR), vec![], None);
        for _ in 0..3 {
            let credential = credentials.get_credential().await.unwrap();
            assert_eq!(credential.key_id, "FIRST");
            assert_eq!(credential.token.as_deref(), Some("token"));
        }
        assert_eq!(scripted.calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn credentials_are_refreshed_before_they_expire() {
        let (credentials, scripted) = provider(
            credentials("FIRST", IN_REFRESH_WINDOW),
            vec![Ok(credentials("SECOND", HOUR))],
            None,
        );
        assert_eq!(credentials.get_credential().await.unwrap().key_id, "SECOND");
        assert_eq!(credentials.get_credential().await.unwrap().key_id, "SECOND");
        assert_eq!(scripted.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_failed_early_refresh_keeps_the_cached_credentials() {
        let (credentials, scripted) = provider(
            credentials("FIRST", IN_REFRESH_WINDOW),
            vec![Err("sts is down".to_string())],
            None,
        );
        assert_eq!(credentials.get_credential().await.unwrap().key_id, "FIRST");
        // The next attempt waits for the retry interval.
        assert_eq!(credentials.get_credential().await.unwrap().key_id, "FIRST");
        assert_eq!(scripted.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_refresh_that_fails_after_the_credentials_expired_is_a_retriable_error() {
        let gate = Arc::new(Notify::new());
        let (credentials, scripted) = provider(
            credentials("FIRST", EXPIRY_MARGIN + Duration::from_secs(1)),
            vec![
                Err("sts is down".to_string()),
                Ok(credentials("SECOND", HOUR)),
            ],
            Some(gate.clone()),
        );
        let upload = tokio::spawn({
            let credentials = credentials.clone();
            async move { credentials.get_credential().await }
        });
        while scripted.calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(1200)).await;
        gate.notify_one();

        let error = upload.await.unwrap().unwrap_err();
        assert!(
            matches!(error, object_store::Error::Generic { .. }),
            "{error:?}"
        );

        // The retry interval of the early refresh does not hold back the next attempt.
        gate.notify_one();
        assert_eq!(credentials.get_credential().await.unwrap().key_id, "SECOND");
    }

    #[tokio::test]
    async fn a_successful_refresh_is_not_repeated_within_the_retry_interval() {
        let (credentials, scripted) = provider(
            credentials("FIRST", IN_REFRESH_WINDOW),
            vec![Ok(credentials("SECOND", IN_REFRESH_WINDOW))],
            None,
        );
        for _ in 0..3 {
            assert_eq!(credentials.get_credential().await.unwrap().key_id, "SECOND");
        }
        assert_eq!(scripted.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn uploads_do_not_wait_for_an_early_refresh() {
        let gate = Arc::new(Notify::new());
        let (credentials, scripted) = provider(
            credentials("FIRST", IN_REFRESH_WINDOW),
            vec![Ok(credentials("SECOND", HOUR))],
            Some(gate.clone()),
        );
        let refreshing = tokio::spawn({
            let credentials = credentials.clone();
            async move { credentials.get_credential().await.unwrap().key_id.clone() }
        });
        while scripted.calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }

        assert_eq!(credentials.get_credential().await.unwrap().key_id, "FIRST");

        gate.notify_one();
        assert_eq!(refreshing.await.unwrap(), "SECOND");
        assert_eq!(scripted.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn expired_credentials_are_refreshed_once_for_concurrent_uploads() {
        let gate = Arc::new(Notify::new());
        let (credentials, scripted) = provider(
            credentials("FIRST", EXPIRED),
            vec![Ok(credentials("SECOND", HOUR))],
            Some(gate.clone()),
        );
        let uploads: Vec<_> = (0..8)
            .map(|_| {
                let credentials = credentials.clone();
                tokio::spawn(
                    async move { credentials.get_credential().await.unwrap().key_id.clone() },
                )
            })
            .collect();
        while scripted.calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        gate.notify_one();
        for upload in uploads {
            assert_eq!(upload.await.unwrap(), "SECOND");
        }
        assert_eq!(scripted.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_failed_refresh_of_expired_credentials_is_a_retriable_error() {
        let (credentials, scripted) = provider(
            credentials("FIRST", EXPIRED),
            vec![
                Err("sts is down".to_string()),
                Ok(credentials("SECOND", HOUR)),
            ],
            None,
        );
        let error = credentials.get_credential().await.unwrap_err();
        assert!(
            matches!(error, object_store::Error::Generic { .. }),
            "{error:?}"
        );
        assert!(error.to_string().contains("sts is down"), "{error}");
        assert_eq!(scripted.calls.load(Ordering::SeqCst), 1);

        // The next attempt asks STS again at once.
        assert_eq!(credentials.get_credential().await.unwrap().key_id, "SECOND");
        assert_eq!(scripted.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn concurrent_uploads_share_a_failed_refresh_of_expired_credentials() {
        let gate = Arc::new(Notify::new());
        let (credentials, scripted) = provider(
            credentials("FIRST", EXPIRED),
            vec![Err("sts is down".to_string())],
            Some(gate.clone()),
        );
        let uploads: Vec<_> = (0..8)
            .map(|_| {
                let credentials = credentials.clone();
                tokio::spawn(async move { credentials.get_credential().await })
            })
            .collect();
        while scripted.calls.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        gate.notify_one();
        for upload in uploads {
            let error = upload.await.unwrap().unwrap_err();
            assert!(
                matches!(error, object_store::Error::Generic { .. }),
                "{error:?}"
            );
        }
        assert_eq!(scripted.calls.load(Ordering::SeqCst), 1);
    }

    fn role() -> AssumeRoleConfig {
        AssumeRoleConfig {
            role_arn: ROLE.to_string(),
            external_id: Some(EXTERNAL_ID.to_string()),
            session_name: DEFAULT_ROLE_SESSION_NAME.to_string(),
        }
    }

    #[tokio::test]
    async fn assumes_the_role_at_sts_once_with_the_external_id() {
        let http = sts_events(&[(200, ASSUME_ROLE_OK)]);
        let credentials =
            AssumedRoleCredentials::assume(&base_config(&http, Some("us-east-1")), &role())
                .await
                .expect("role assumed");

        for _ in 0..2 {
            let credential = credentials.get_credential().await.unwrap();
            assert_eq!(credential.key_id, "ASIAASSUMED");
            assert_eq!(credential.token.as_deref(), Some("token"));
        }

        let requests: Vec<_> = http.actual_requests().collect();
        assert_eq!(requests.len(), 1);
        let body = std::str::from_utf8(requests[0].body().bytes().unwrap()).unwrap();
        assert!(body.contains("Action=AssumeRole"), "{body}");
        assert!(body.contains("ExternalId=tenant%3Aabc"), "{body}");
        assert!(
            body.contains("RoleSessionName=streamling-s3-sink"),
            "{body}"
        );
        assert!(
            body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A123456789012%3Arole%2Fpartner-role"),
            "{body}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn startup_fails_when_sts_does_not_answer() {
        #[derive(Debug)]
        struct Hangs;
        impl ProvideCredentials for Hangs {
            fn provide_credentials<'a>(&'a self) -> ProvideCredentialsFuture<'a>
            where
                Self: 'a,
            {
                ProvideCredentialsFuture::new(std::future::pending())
            }
        }
        let base = base_config(&sts_events(&[]), Some("us-east-1"))
            .into_builder()
            .credentials_provider(SharedCredentialsProvider::new(Hangs))
            .build();
        let error = AssumedRoleCredentials::assume(&base, &role())
            .await
            .expect_err("timed out")
            .to_string();
        assert!(error.contains("no answer from STS"), "{error}");
        assert!(error.contains(ROLE), "{error}");
    }

    #[tokio::test]
    async fn denied_assume_role_fails_with_the_role_and_external_id() {
        let http = sts_events(&[(403, ASSUME_ROLE_DENIED)]);
        let error = AssumedRoleCredentials::assume(&base_config(&http, Some("us-east-1")), &role())
            .await
            .expect_err("denied")
            .to_string();
        assert!(error.starts_with("s3_sink:"), "{error}");
        assert!(error.contains(ROLE), "{error}");
        assert!(error.contains(EXTERNAL_ID), "{error}");
        assert!(error.contains("AccessDenied"), "{error}");
    }
}
