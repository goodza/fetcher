//! Child-process groups with cooperative cancellation and descendant cleanup.
use std::io;
use std::process::{ExitStatus, Output, Stdio};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};

use crate::cancel;

pub(crate) struct GroupedChild {
    child: Child,
    root_pid: Option<u32>,
    finished: bool,
}

impl GroupedChild {
    pub(crate) fn spawn(command: &mut Command) -> io::Result<Self> {
        #[cfg(unix)]
        command.process_group(0);
        command.kill_on_drop(true);
        let child = command.spawn()?;
        let root_pid = child.id();
        Ok(Self {
            child,
            root_pid,
            finished: false,
        })
    }

    pub(crate) fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.child.stdout.take()
    }

    pub(crate) fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.child.stderr.take()
    }

    pub(crate) fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.child.stdin.take()
    }

    fn kill_tree(&mut self) {
        #[cfg(unix)]
        if let Some(root) = self.root_pid {
            if root > 0 {
                let root_i32 = root as i32;
                // Kill descendants that escaped the process group (for example a
                // browser placed in a separate session by ChromeDriver).
                for pid in linux_descendants(root) {
                    unsafe {
                        libc::kill(pid as i32, libc::SIGKILL);
                    }
                }
                // The child is its own process-group leader (process_group(0)).
                unsafe {
                    libc::kill(-root_i32, libc::SIGKILL);
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = self.child.start_kill();
        }
    }

    pub(crate) async fn terminate(&mut self) {
        self.kill_tree();
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
        self.finished = true;
    }

    pub(crate) async fn kill_and_wait(&mut self) -> io::Result<ExitStatus> {
        self.kill_tree();
        let _ = self.child.start_kill();
        let status = self.child.wait().await;
        if status.is_ok() {
            self.finished = true;
        }
        status
    }

    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        self.child.stdin.take();
        if cancel::is_cancelled() {
            self.terminate().await;
            return Err(interrupted());
        }
        enum Outcome {
            Finished(io::Result<ExitStatus>),
            Cancelled,
        }
        let outcome = {
            let wait = self.child.wait();
            tokio::pin!(wait);
            let cancelled = cancel::cancelled();
            tokio::pin!(cancelled);
            tokio::select! {
                biased;
                _ = &mut cancelled => Outcome::Cancelled,
                result = &mut wait => Outcome::Finished(result),
            }
        };
        match outcome {
            Outcome::Finished(result) => {
                if result.is_ok() {
                    self.finished = true;
                }
                result
            }
            Outcome::Cancelled => {
                self.terminate().await;
                Err(interrupted())
            }
        }
    }

    pub(crate) async fn wait_with_output(
        &mut self,
        deadline: Option<Duration>,
    ) -> io::Result<Output> {
        self.child.stdin.take();
        let mut stdout = self.child.stdout.take();
        let mut stderr = self.child.stderr.take();
        enum Outcome {
            Finished(io::Result<Output>),
            Cancelled,
            TimedOut,
        }
        let outcome = if cancel::is_cancelled() {
            Outcome::Cancelled
        } else {
            let work = async {
                let (status, stdout, stderr) = tokio::try_join!(
                    self.child.wait(),
                    read_pipe(&mut stdout),
                    read_pipe(&mut stderr)
                )?;
                Ok(Output {
                    status,
                    stdout,
                    stderr,
                })
            };
            tokio::pin!(work);
            let cancelled = cancel::cancelled();
            tokio::pin!(cancelled);
            match deadline {
                Some(deadline) => {
                    let sleep = tokio::time::sleep(deadline);
                    tokio::pin!(sleep);
                    tokio::select! {
                        biased;
                        _ = &mut cancelled => Outcome::Cancelled,
                        _ = &mut sleep => Outcome::TimedOut,
                        result = &mut work => Outcome::Finished(result),
                    }
                }
                None => {
                    tokio::select! {
                        biased;
                        _ = &mut cancelled => Outcome::Cancelled,
                        result = &mut work => Outcome::Finished(result),
                    }
                }
            }
        };
        match outcome {
            Outcome::Finished(result) => {
                if result.is_ok() {
                    self.finished = true;
                }
                result
            }
            Outcome::Cancelled => {
                self.terminate().await;
                Err(interrupted())
            }
            Outcome::TimedOut => {
                self.terminate().await;
                Err(io::Error::new(io::ErrorKind::TimedOut, "process timed out"))
            }
        }
    }
}

impl Drop for GroupedChild {
    fn drop(&mut self) {
        if !self.finished {
            self.kill_tree();
        }
    }
}

fn interrupted() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "process cancelled")
}

async fn read_pipe<R: AsyncRead + Unpin>(pipe: &mut Option<R>) -> io::Result<Vec<u8>> {
    let mut contents = Vec::new();
    if let Some(pipe) = pipe.as_mut() {
        pipe.read_to_end(&mut contents).await?;
    }
    Ok(contents)
}

pub(crate) async fn run_output(
    command: &mut Command,
    deadline: Option<Duration>,
) -> io::Result<Output> {
    if cancel::is_cancelled() {
        return Err(interrupted());
    }
    command.stdout(Stdio::piped());
    command.stderr(Stdio::piped());
    let mut child = GroupedChild::spawn(command)?;
    child.wait_with_output(deadline).await
}

pub(crate) async fn run_status(command: &mut Command) -> io::Result<ExitStatus> {
    if cancel::is_cancelled() {
        return Err(interrupted());
    }
    let mut child = GroupedChild::spawn(command)?;
    child.take_stdin();
    child.take_stdout();
    child.take_stderr();
    child.wait().await
}

#[cfg(target_os = "linux")]
fn linux_descendants(root: u32) -> Vec<u32> {
    use std::collections::HashMap;

    let mut parents: HashMap<u32, Vec<u32>> = HashMap::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    for entry in entries.flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        let Some(end_comm) = stat.rfind(')') else {
            continue;
        };
        let mut fields = stat[end_comm + 1..].split_whitespace();
        let _state = fields.next();
        let Some(ppid) = fields.next().and_then(|value| value.parse::<u32>().ok()) else {
            continue;
        };
        parents.entry(ppid).or_default().push(pid);
    }

    let mut descendants = Vec::new();
    let mut stack = parents.remove(&root).unwrap_or_default();
    while let Some(pid) = stack.pop() {
        if let Some(children) = parents.remove(&pid) {
            stack.extend(children);
        }
        descendants.push(pid);
    }
    descendants
}

#[cfg(not(target_os = "linux"))]
fn linux_descendants(_root: u32) -> Vec<u32> {
    Vec::new()
}
