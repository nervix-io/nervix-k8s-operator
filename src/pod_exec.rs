//! The commands the operator runs in the Nervix container of a node's pod, through the Kubernetes
//! exec API: `nervix-cli` while it initializes a cluster, and the reads and the SIGHUP that bring a
//! running node onto renewed interconnect credentials.
//!
//! A command runs to its end within a timeout, and the operator keeps a bounded part of what it
//! printed, draining the rest while the command runs so that a full pipe never holds it up.

use std::time::Duration;

use k8s_openapi::{api::core::v1::Pod, apimachinery::pkg::apis::meta::v1::Status};
use kube::{Api, api::AttachParams};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt};

use crate::manifests;

/// How many bytes of each output stream of one command the operator keeps.
const OUTPUT_LIMIT: u64 = 64 * 1024;

#[derive(Debug, Error)]
pub enum ExecError {
    #[error("could not run {program} in pod {pod}: {source}")]
    Exec {
        program: &'static str,
        pod: String,
        #[source]
        source: Box<kube::Error>,
    },
    #[error("the exec of {program} in pod {pod} attached no {stream}")]
    MissingStream {
        program: &'static str,
        pod: String,
        stream: &'static str,
    },
    #[error("could not read the {stream} of {program} in pod {pod}: {source}")]
    Output {
        program: &'static str,
        pod: String,
        stream: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error("{program} in pod {pod} did not finish within {timeout:?}")]
    TimedOut {
        program: &'static str,
        pod: String,
        timeout: Duration,
    },
}

/// What one command printed, and whether it exited successfully.
#[derive(Debug)]
pub struct ExecOutput {
    pub succeeded: bool,
    pub stdout: BoundedOutput,
    pub stderr: BoundedOutput,
}

/// The first `OUTPUT_LIMIT` bytes of one output stream.
#[derive(Debug)]
pub struct BoundedOutput {
    pub kept: Vec<u8>,
    /// Whether `kept` is everything the stream carried.
    pub complete: bool,
}

impl BoundedOutput {
    /// The kept bytes as text, with every invalid sequence replaced.
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.kept).into_owned()
    }
}

/// The Nervix container of one pod.
pub struct NodeContainer {
    pods: Api<Pod>,
    pod: String,
}

impl NodeContainer {
    pub fn new(pods: Api<Pod>, pod: String) -> Self {
        Self { pods, pod }
    }

    /// Runs `command`, which starts `program`, to its end within `timeout`.
    pub async fn run(
        &self,
        program: &'static str,
        command: Vec<String>,
        timeout: Duration,
    ) -> Result<ExecOutput, ExecError> {
        match tokio::time::timeout(timeout, self.exec(program, command)).await {
            Ok(output) => output,
            Err(_elapsed) => Err(ExecError::TimedOut {
                program,
                pod: self.pod.clone(),
                timeout,
            }),
        }
    }

    async fn exec(
        &self,
        program: &'static str,
        command: Vec<String>,
    ) -> Result<ExecOutput, ExecError> {
        let parameters = AttachParams::default()
            .container(manifests::CONTAINER_NAME)
            .stdin(false)
            .stdout(true)
            .stderr(true);
        let mut process = self
            .pods
            .exec(&self.pod, command, &parameters)
            .await
            .map_err(|source| ExecError::Exec {
                program,
                pod: self.pod.clone(),
                source: Box::new(source),
            })?;
        let missing = |stream| ExecError::MissingStream {
            program,
            pod: self.pod.clone(),
            stream,
        };
        let stdout = process.stdout().ok_or_else(|| missing("stdout"))?;
        let stderr = process.stderr().ok_or_else(|| missing("stderr"))?;
        let status = process
            .take_status()
            .ok_or_else(|| missing("exit status"))?;
        // The streams are drained while the process runs, so a full pipe never holds it up.
        let (stdout, stderr, status) =
            tokio::join!(read_bounded(stdout), read_bounded(stderr), status);
        let unreadable = |stream, source| ExecError::Output {
            program,
            pod: self.pod.clone(),
            stream,
            source,
        };
        let stdout = stdout.map_err(|source| unreadable("stdout", source))?;
        let stderr = stderr.map_err(|source| unreadable("stderr", source))?;
        Ok(ExecOutput {
            succeeded: exited_successfully(status.as_ref()),
            stdout,
            stderr,
        })
    }
}

/// Reads a stream to its end and keeps its first `OUTPUT_LIMIT` bytes.
async fn read_bounded(mut stream: impl AsyncRead + Unpin) -> std::io::Result<BoundedOutput> {
    let mut kept = Vec::new();
    (&mut stream)
        .take(OUTPUT_LIMIT)
        .read_to_end(&mut kept)
        .await?;
    let dropped = tokio::io::copy(&mut stream, &mut tokio::io::sink()).await?;
    Ok(BoundedOutput {
        kept,
        complete: dropped == 0,
    })
}

/// Whether the exec's final status reports a zero exit status.
fn exited_successfully(status: Option<&Status>) -> bool {
    let Some(status) = status else {
        return false;
    };
    status.status.as_deref() == Some("Success")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_stream_within_the_limit_is_kept_whole() {
        let output = read_bounded(&b"SigCgt:\t0000000000004a03\n"[..])
            .await
            .expect("the stream reads");

        assert_eq!(output.kept, b"SigCgt:\t0000000000004a03\n");
        assert!(output.complete);
    }

    #[tokio::test]
    async fn a_stream_beyond_the_limit_keeps_its_first_bytes_and_says_so() {
        let limit = usize::try_from(OUTPUT_LIMIT).expect("the limit fits in memory");
        let long = vec![b'x'; limit + 1];

        let output = read_bounded(long.as_slice())
            .await
            .expect("the stream reads");

        assert_eq!(output.kept.len(), limit);
        assert!(!output.complete);
    }

    #[test]
    fn only_a_success_status_is_a_successful_exit() {
        let success = Status {
            status: Some("Success".to_string()),
            ..Default::default()
        };
        let failure = Status {
            status: Some("Failure".to_string()),
            ..Default::default()
        };

        assert!(exited_successfully(Some(&success)));
        assert!(!exited_successfully(Some(&failure)));
        assert!(!exited_successfully(None));
    }
}
