use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PgkeelError {
    #[error("I/O error: {message}")]
    Io { message: String, fix_hint: String },

    #[error("Source error: {message}")]
    Source {
        message: String,
        fix_hint: String,
        retryable: bool,
    },

    #[error("Target PostgreSQL error: {message}")]
    TargetDb {
        message: String,
        fix_hint: String,
        retryable: bool,
    },

    #[error("Schema conflict: {message}")]
    SchemaConflict { message: String, fix_hint: String },

    #[error("COPY stream error: {message}")]
    Copy { message: String, fix_hint: String },

    #[error("Configuration error: {message}")]
    Config { message: String, fix_hint: String },
}

#[derive(Debug, Clone, Serialize)]
pub struct ErrorEnvelope {
    pub ok: bool,
    pub code: &'static str,
    pub message: String,
    pub fix_hint: String,
    pub retryable: bool,
}

impl PgkeelError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Io { .. } => "E_IO",
            Self::Source { .. } => "E_SOURCE",
            Self::TargetDb { .. } => "E_TARGET_DB",
            Self::SchemaConflict { .. } => "E_SCHEMA_CONFLICT",
            Self::Copy { .. } => "E_COPY",
            Self::Config { .. } => "E_CONFIG",
        }
    }

    pub fn fix_hint(&self) -> &str {
        match self {
            Self::Io { fix_hint, .. }
            | Self::Source { fix_hint, .. }
            | Self::TargetDb { fix_hint, .. }
            | Self::SchemaConflict { fix_hint, .. }
            | Self::Copy { fix_hint, .. }
            | Self::Config { fix_hint, .. } => fix_hint,
        }
    }

    pub fn retryable(&self) -> bool {
        match self {
            Self::Source { retryable, .. } | Self::TargetDb { retryable, .. } => *retryable,
            _ => false,
        }
    }

    pub fn exit_code(&self) -> u8 {
        match self {
            Self::SchemaConflict { .. } => 1,
            _ => 2,
        }
    }

    pub fn to_envelope(&self) -> ErrorEnvelope {
        ErrorEnvelope {
            ok: false,
            code: self.code(),
            message: self.to_string(),
            fix_hint: self.fix_hint().to_string(),
            retryable: self.retryable(),
        }
    }

    pub fn io(err: impl std::fmt::Display, path: &str) -> Self {
        Self::Io {
            message: format!("{path}: {err}"),
            fix_hint: format!("Verify `{path}` exists and is readable/writable."),
        }
    }

    pub fn source(
        message: impl Into<String>,
        fix_hint: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self::Source {
            message: message.into(),
            fix_hint: fix_hint.into(),
            retryable,
        }
    }

    pub fn target(
        message: impl Into<String>,
        fix_hint: impl Into<String>,
        retryable: bool,
    ) -> Self {
        Self::TargetDb {
            message: message.into(),
            fix_hint: fix_hint.into(),
            retryable,
        }
    }

    pub fn config(message: impl Into<String>, fix_hint: impl Into<String>) -> Self {
        Self::Config {
            message: message.into(),
            fix_hint: fix_hint.into(),
        }
    }
}

pub type Result<T> = std::result::Result<T, PgkeelError>;
