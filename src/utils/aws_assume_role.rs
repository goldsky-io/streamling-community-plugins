//! `sts:AssumeRole` options shared by the AWS sinks.

use crate::utils::plugin_options::PluginOptions;
use aws_config::SdkConfig;
use aws_config::sts::AssumeRoleProvider;
use aws_credential_types::provider::error::CredentialsError;
use aws_sdk_sqs::error::DisplayErrorContext;
use streamling_plugin::PluginError;
use tracing::warn;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssumeRoleConfig {
    pub role_arn: String,
    pub external_id: Option<String>,
    pub session_name: String,
}

impl AssumeRoleConfig {
    /// `None` without `role_arn`. Operators may set `external_id` on every sink, so alone
    /// it's ignored.
    pub fn from_options(
        opts: &PluginOptions,
        default_session_name: &str,
    ) -> Result<Option<Self>, PluginError> {
        let Some(role_arn) = opts.lookup_non_empty("role_arn") else {
            return Ok(None);
        };
        let plugin = opts.plugin_name();
        validate_role_arn(plugin, &role_arn)?;
        // Env only: the operator, not the pipeline author, chooses the external ID.
        let external_id = opts.env_non_empty("external_id");
        if external_id.is_none() && opts.lookup_non_empty("external_id").is_some() {
            warn!(
                "{plugin}: external_id in YAML is ignored; it is read only from {}",
                opts.env_key("external_id")
            );
        }
        if let Some(id) = &external_id {
            validate_external_id(plugin, id)?;
        }
        let session_name = opts
            .lookup_non_empty("role_session_name")
            .unwrap_or_else(|| default_session_name.to_string());
        validate_session_name(plugin, &session_name)?;
        Ok(Some(AssumeRoleConfig {
            role_arn,
            external_id,
            session_name,
        }))
    }
}

/// Base credentials, region and HTTP client come from `base`.
pub async fn assume_role_provider(base: &SdkConfig, role: &AssumeRoleConfig) -> AssumeRoleProvider {
    let mut builder = AssumeRoleProvider::builder(&role.role_arn)
        .session_name(&role.session_name)
        .configure(base);
    if let Some(external_id) = &role.external_id {
        builder = builder.external_id(external_id);
    }
    builder.build().await
}

pub fn assume_role_error(
    plugin: &str,
    role: &AssumeRoleConfig,
    error: &CredentialsError,
) -> PluginError {
    let hint = if matches!(error, CredentialsError::ProviderError(_)) {
        " The role's trust policy must allow this pipeline's AWS identity and that external ID."
    } else {
        ""
    };
    PluginError::Internal(format!(
        "{plugin}: could not assume role {} with external ID {}: {}.{hint}",
        role.role_arn,
        role.external_id.as_deref().unwrap_or("(none)"),
        DisplayErrorContext(error)
    ))
}

fn invalid(plugin: &str, reason: impl std::fmt::Display) -> PluginError {
    PluginError::Internal(format!("{plugin}: {reason}"))
}

/// `arn:<partition>:iam::<12-digit account>:role/<path/name>`.
fn validate_role_arn(plugin: &str, arn: &str) -> Result<(), PluginError> {
    let parts: Vec<&str> = arn.splitn(6, ':').collect();
    let valid = parts.len() == 6
        && parts[0] == "arn"
        && parts[1].starts_with("aws")
        && parts[2] == "iam"
        && parts[3].is_empty()
        && parts[4].len() == 12
        && parts[4].bytes().all(|b| b.is_ascii_digit())
        && parts[5].len() > "role/".len()
        && parts[5].starts_with("role/");
    if valid {
        Ok(())
    } else {
        Err(invalid(
            plugin,
            format!(
                "role_arn '{arn}' is not an IAM role ARN (arn:aws:iam::<account-id>:role/<name>)"
            ),
        ))
    }
}

fn is_sts_name_char(c: char, extra: &str) -> bool {
    c.is_ascii_alphanumeric() || "_+=,.@-".contains(c) || extra.contains(c)
}

/// STS RoleSessionName: 2-64 chars of `[\w+=,.@-]`.
fn validate_session_name(plugin: &str, name: &str) -> Result<(), PluginError> {
    if (2..=64).contains(&name.len()) && name.chars().all(|c| is_sts_name_char(c, "")) {
        Ok(())
    } else {
        Err(invalid(
            plugin,
            format!(
                "role_session_name '{name}' must be 2-64 characters of letters, digits and _+=,.@-"
            ),
        ))
    }
}

/// STS ExternalId: 2-1224 chars of `[\w+=,.@:/-]`.
fn validate_external_id(plugin: &str, id: &str) -> Result<(), PluginError> {
    if (2..=1224).contains(&id.len()) && id.chars().all(|c| is_sts_name_char(c, ":/")) {
        Ok(())
    } else {
        Err(invalid(
            plugin,
            "external_id must be 2-1224 characters of letters, digits and _+=,.@:/-",
        ))
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use aws_config::{BehaviorVersion, SdkConfig};
    use aws_credential_types::Credentials;
    use aws_credential_types::provider::SharedCredentialsProvider;
    use aws_smithy_async::rt::sleep::{SharedAsyncSleep, TokioSleep};
    use aws_smithy_async::time::SharedTimeSource;
    use aws_smithy_http_client::test_util::{ReplayEvent, StaticReplayClient};
    use aws_smithy_types::body::SdkBody;
    use aws_types::region::Region;

    pub(crate) const ROLE: &str = "arn:aws:iam::123456789012:role/partner-role";
    pub(crate) const EXTERNAL_ID: &str = "tenant:abc";

    pub(crate) const ASSUME_ROLE_OK: &str = r#"<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials><AccessKeyId>ASIAASSUMED</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken><Expiration>2099-01-01T00:00:00Z</Expiration></Credentials><AssumedRoleUser><AssumedRoleId>AROAEXAMPLE:streamling-sqs-sink</AssumedRoleId><Arn>arn:aws:sts::123456789012:assumed-role/partner-role/streamling-sqs-sink</Arn></AssumedRoleUser></AssumeRoleResult></AssumeRoleResponse>"#;

    pub(crate) const ASSUME_ROLE_DENIED: &str = r#"<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>not authorized to perform: sts:AssumeRole</Message></Error><RequestId>req-1</RequestId></ErrorResponse>"#;

    pub(crate) fn sts_events(responses: &[(u16, &str)]) -> StaticReplayClient {
        StaticReplayClient::new(
            responses
                .iter()
                .map(|(status, body)| {
                    ReplayEvent::new(
                        http::Request::builder()
                            .uri("https://sts.us-east-1.amazonaws.com/")
                            .body(SdkBody::empty())
                            .unwrap(),
                        http::Response::builder()
                            .status(*status)
                            .body(SdkBody::from(*body))
                            .unwrap(),
                    )
                })
                .collect(),
        )
    }

    /// Built by hand so host AWS env or profiles (e.g. `AWS_ENDPOINT_URL`) can't redirect STS.
    pub(crate) fn base_config(http: &StaticReplayClient, region: Option<&str>) -> SdkConfig {
        SdkConfig::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(region.map(|r| Region::new(r.to_string())))
            .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
                "AKIDBASE",
                "base-secret",
                None,
                None,
                "test",
            )))
            .http_client(http.clone())
            .sleep_impl(SharedAsyncSleep::new(TokioSleep::new()))
            .time_source(SharedTimeSource::default())
            .build()
    }
}
