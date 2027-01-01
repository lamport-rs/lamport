//! How a node signs in to PostgreSQL.
//!
//! The driver can't run code before it signs in. So the output of a password command is part of the options of the
//! pool. It is replaced there on a schedule, and as soon as the database refuses it.

use std::process::{Output, Stdio};
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgSslMode};
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::postgres::connections::Connections;
use crate::{DatabaseError, Error, Password, PostgresServer, Result, TlsMode};

/// How often a password command runs. Tokens of the cloud providers are valid for at least 15 minutes, so that one
/// failure and the next attempts fit in.
pub(crate) const RENEWAL: Duration = Duration::from_mins(5);

/// How long a node waits after a password command failed.
const RETRY: Duration = Duration::from_secs(30);

/// How long a node waits after a run until a refused sign-in starts the next one. A password that stays wrong would
/// otherwise start one with every call.
const PAUSE: Duration = Duration::from_secs(5);

/// How long a password command can take.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);

/// Returns the options for connections to `server`, with its password if it has one.
pub(super) async fn options(server: &PostgresServer) -> Result<PgConnectOptions> {
    let tls = &server.tls;
    // The driver reads them for each connection, and its errors don't name the file.
    for file in [&tls.ca_file, &tls.cert_file, &tls.key_file].into_iter().flatten() {
        if let Err(error) = tokio::fs::read(file).await {
            let message = format!("cannot read {}: {error}", file.display());
            return Err(Error::Database(DatabaseError::message(message)));
        }
    }
    // The file with passwords of PostgreSQL's own clients isn't read. Their environment variables are, for what has no
    // setting or isn't set.
    let mut options = PgConnectOptions::new_without_pgpass()
        .port(server.port)
        .database(&server.name)
        .username(&server.user)
        .ssl_mode(match tls.mode {
            TlsMode::Disable => PgSslMode::Disable,
            TlsMode::Prefer => PgSslMode::Prefer,
            TlsMode::Require => PgSslMode::Require,
            TlsMode::VerifyFull => PgSslMode::VerifyFull,
        });
    options = if server.host.starts_with('/') {
        options.socket(&server.host)
    } else {
        options.host(&server.host)
    };
    if let Some(file) = &tls.ca_file {
        options = options.ssl_root_cert(file);
    }
    if let Some(file) = &tls.cert_file {
        options = options.ssl_client_cert(file);
    }
    if let Some(file) = &tls.key_file {
        options = options.ssl_client_key(file);
    }
    Ok(match &server.password {
        Password::None => options,
        Password::Fixed(password) => options.password(password),
        Password::Command { program, args } => options.password(&printed(program, args, COMMAND_TIMEOUT).await?),
    })
}

/// The program that prints the password, and when it ran.
pub(super) struct PasswordCommand {
    program: String,
    args: Vec<String>,
    /// Locked during a run, so that those who need a new password at the same time share it.
    runs: Mutex<Runs>,
}

#[derive(Default)]
struct Runs {
    /// The end of the last run.
    ended: Option<Instant>,
    /// The end of the last run that printed a password.
    succeeded: Option<Instant>,
}

impl PasswordCommand {
    /// Returns the command of `password`, if it has one.
    pub(super) fn of(password: &Password) -> Option<Self> {
        let Password::Command { program, args } = password else {
            return None;
        };
        Some(Self {
            program: program.clone(),
            args: args.clone(),
            runs: Mutex::default(),
        })
    }

    /// Runs the command every `interval`, and uses each password for new connections of `connections`. Never returns.
    pub(super) async fn repeat(&self, connections: &Connections, interval: Duration) {
        let mut wait = interval;
        loop {
            tokio::time::sleep(wait).await;
            let renewed = self.run(connections, &mut *self.runs.lock().await).await;
            wait = if renewed { interval } else { RETRY.min(interval) };
        }
    }

    /// Returns whether `connections` have a password from after `began`, when one was used that the database refused.
    /// Runs the command for it, unless it ran just now.
    pub(super) async fn renewed_since(&self, began: Instant, connections: &Connections) -> bool {
        let mut runs = self.runs.lock().await;
        if runs.succeeded.is_some_and(|succeeded| succeeded > began) {
            return true;
        }
        if runs.ended.is_some_and(|ended| ended.elapsed() < PAUSE) {
            return false;
        }
        self.run(connections, &mut runs).await
    }

    /// Runs the command once. Returns whether it printed a password.
    async fn run(&self, connections: &Connections, runs: &mut Runs) -> bool {
        let printed = printed(&self.program, &self.args, COMMAND_TIMEOUT).await;
        match &printed {
            Ok(password) => connections.sign_in_with(password),
            Err(error) => {
                tracing::warn!(name: "store.password.failed", "{error}. New connections use the last password");
            }
        }
        runs.ended = Some(Instant::now());
        if printed.is_ok() {
            runs.succeeded = runs.ended;
        }
        printed.is_ok()
    }
}

/// Runs a password command for at most `patience`, and returns what it printed. The error contains no output and no
/// argument, because both can be secret.
async fn printed(program: &str, args: &[String], patience: Duration) -> Result<String> {
    let failed = |reason: &str| {
        let message = format!("the password command {program} {reason}");
        Error::Database(DatabaseError::message(message))
    };
    let run = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let Output { status, stdout, stderr } = tokio::time::timeout(patience, run)
        .await
        .map_err(|_elapsed| failed(&format!("did not end within {patience:?}")))?
        .map_err(|error| failed(&format!("cannot run: {error}")))?;
    if !status.success() {
        let errors = String::from_utf8_lossy(&stderr);
        return Err(failed(&format!("failed with {status}: {}", errors.trim())));
    }
    let password = String::from_utf8(stdout).map_err(|_invalid| failed("printed no text"))?;
    let password = password.trim_end_matches(['\r', '\n']);
    if password.is_empty() {
        return Err(failed("printed nothing"));
    }
    Ok(password.to_owned())
}

#[cfg(all(test, unix))]
mod tests {
    use std::path::PathBuf;
    use std::time::Duration;

    use sqlx::postgres::PgPoolOptions;
    use sqlx::{Connection as _, PgConnection};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
    use tokio::time::timeout;

    use super::{PasswordCommand, options, printed};
    use crate::postgres::connections::{Connections, Pools};
    use crate::postgres::is_away;
    use crate::{Password, PostgresServer, Tls, TlsMode};

    /// The path of a file of this test.
    fn temporary(name: &str) -> String {
        let file = std::env::temp_dir().join(format!("lamport-{name}-{}", std::process::id()));
        file.to_str().unwrap().to_owned()
    }

    async fn sh(script: &str) -> Result<String, String> {
        let printed = printed("sh", &["-c".to_owned(), script.to_owned()], Duration::from_secs(2)).await;
        printed.map_err(|error| error.to_string())
    }

    #[tokio::test]
    async fn a_password_command_prints_the_password() {
        assert_eq!(sh("printf 'a b\\r\\n\\n'").await.unwrap(), "a b");
        // What it says besides is no part of it.
        assert_eq!(sh("echo note >&2; echo secret").await.unwrap(), "secret");
    }

    #[tokio::test]
    async fn a_password_command_that_fails_is_described_without_its_output() {
        for (script, expected) in [
            (
                "echo hunter2; echo denied >&2; exit 3",
                "sh failed with exit status: 3: denied",
            ),
            ("true", "sh printed nothing"),
            ("printf '\\377hunter2'", "sh printed no text"),
        ] {
            let error = sh(script).await.unwrap_err();
            assert_eq!(error, format!("the password command {expected}"));
        }
        let error = printed("/missing/program", &["hunter2".to_owned()], Duration::from_secs(2)).await;
        let error = error.unwrap_err().to_string();
        assert!(
            error.starts_with("the password command /missing/program cannot run: "),
            "{error}"
        );
        assert!(!error.contains("hunter2"), "{error}");
    }

    #[tokio::test]
    async fn a_password_command_that_hangs_is_ended() {
        let file = temporary("hanging");
        let error = sh(&format!("echo $$ > '{file}'; exec sleep 600")).await.unwrap_err();
        assert_eq!(error, "the password command sh did not end within 2s");

        let process = std::fs::read_to_string(&file).unwrap();
        let process = process.trim();
        let gone = async {
            while sh(&format!("kill -0 {process} && echo alive")).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        timeout(Duration::from_secs(10), gone).await.expect("the process ends");
        std::fs::remove_file(&file).unwrap();
    }

    #[tokio::test]
    async fn a_certificate_that_cannot_be_read_is_named() {
        let (present, missing) = (temporary("certificate"), "/missing/file.pem");
        std::fs::write(&present, "").unwrap();
        let file = |path: &str| Some(PathBuf::from(path));
        for (ca_file, cert_file, key_file) in [
            (file(missing), None, None),
            (file(&present), file(missing), file(&present)),
            (None, file(&present), file(missing)),
        ] {
            let tls = Tls {
                mode: TlsMode::VerifyFull,
                ca_file,
                cert_file,
                key_file,
            };
            let server = PostgresServer {
                tls,
                ..PostgresServer::default()
            };
            let error = options(&server).await.unwrap_err().to_string();
            assert!(error.starts_with("cannot read /missing/file.pem: "), "{error}");
        }
        std::fs::remove_file(&present).unwrap();
    }

    #[tokio::test]
    async fn the_options_have_everything_of_the_server() {
        let files = ["ca", "cert", "key"].map(temporary);
        for file in &files {
            std::fs::write(file, "").unwrap();
        }
        let [ca_file, cert_file, key_file] = files.clone().map(|file| Some(PathBuf::from(file)));
        let server = PostgresServer {
            host: "db".to_owned(),
            port: 6432,
            name: "events".to_owned(),
            user: "me".to_owned(),
            tls: Tls {
                mode: TlsMode::VerifyFull,
                ca_file,
                cert_file,
                key_file,
            },
            ..PostgresServer::default()
        };
        let options = options(&server).await.unwrap();
        assert_eq!(
            (options.get_host(), options.get_port(), options.get_socket()),
            ("db", 6432, None)
        );
        assert_eq!((options.get_database(), options.get_username()), (Some("events"), "me"));
        // The driver has no other way to read them.
        let shown = format!("{options:?}");
        for part in files.iter().map(String::as_str).chain(["VerifyFull"]) {
            assert!(shown.contains(part), "{part}: {shown}");
        }

        let host = "/run/postgresql".to_owned();
        let server = PostgresServer { host, ..server };
        let options = super::options(&server).await.unwrap();
        assert_eq!(options.get_socket(), Some(&PathBuf::from("/run/postgresql")));
        for file in &files {
            std::fs::remove_file(file).unwrap();
        }
    }

    /// Plays PostgreSQL, which accepts only the password `right`, and refuses others with `code`. Returns its
    /// port, and the passwords it receives.
    async fn asking(right: &'static str, code: &'static str) -> (u16, UnboundedReceiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (hearing, heard) = unbounded_channel();
        tokio::spawn(async move {
            let mut open = Vec::new();
            while let Ok((mut client, _)) = listener.accept().await {
                let rest = client.read_u32().await.unwrap() - 4;
                client.read_exact(&mut vec![0; rest as usize]).await.unwrap();
                // Asks for the password as plain text.
                client.write_all(b"R\0\0\0\x08\0\0\0\x03").await.unwrap();
                assert_eq!(client.read_u8().await.unwrap(), b'p');
                let rest = client.read_u32().await.unwrap() - 4;
                let mut password = vec![0; rest as usize];
                client.read_exact(&mut password).await.unwrap();
                password.pop();
                let password = String::from_utf8(password).unwrap();
                let accepted = password == right;
                hearing.send(password).unwrap();
                if accepted {
                    client.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").await.unwrap();
                    open.push(client);
                } else {
                    let refusal = format!("E\0\0\0\x25SFATAL\0VFATAL\0C{code}\0Mwrong one\0\0");
                    client.write_all(refusal.as_bytes()).await.unwrap();
                }
            }
        });
        (port, heard)
    }

    /// Returns connections to the played server on `port`, which begin with the password `first`. Their command needs
    /// `seconds` to print the password in `file`, and adds a line to a file next to it.
    async fn connections_to(port: u16, file: &str, seconds: &str) -> Connections {
        let server = PostgresServer {
            host: "127.0.0.1".to_owned(),
            port,
            password: Password::Fixed("first".to_owned()),
            tls: Tls {
                mode: TlsMode::Disable,
                ..Tls::default()
            },
            ..PostgresServer::default()
        };
        let pool = PgPoolOptions::new().connect_lazy_with(options(&server).await.unwrap());
        let script = "echo run >> \"$0.runs\"; sleep \"$1\"; cat \"$0\"";
        let command = Password::Command {
            program: "sh".to_owned(),
            args: ["-c", script, file, seconds].map(str::to_owned).to_vec(),
        };
        let pools = Pools {
            main: pool.clone(),
            appends: pool,
        };
        Connections::new(pools, PasswordCommand::of(&command))
    }

    /// Removes the files of a test, and returns how often the command ran.
    fn runs_at_the_end(file: &str) -> usize {
        let runs = format!("{file}.runs");
        let ran = std::fs::read_to_string(&runs).unwrap().lines().count();
        std::fs::remove_file(&runs).unwrap();
        std::fs::remove_file(file).unwrap();
        ran
    }

    #[tokio::test]
    async fn refused_sign_ins_share_one_run_of_the_command_and_are_repeated() {
        // PostgreSQL, and PgBouncer in front of it.
        for code in ["28P01", "08P01"] {
            let (port, _heard) = asking("second", code).await;
            let file = temporary("refused");
            std::fs::write(&file, "second\n").unwrap();
            let connections = connections_to(port, &file, "0.2").await;

            let (one, two, three) = tokio::join!(connections.acquire(), connections.acquire(), connections.acquire());
            for signed_in in [one, two, three] {
                signed_in.expect(code);
            }
            assert_eq!(runs_at_the_end(&file), 1, "{code}");
        }
    }

    #[tokio::test]
    async fn a_password_that_stays_wrong_runs_the_command_again_only_after_a_pause() {
        let (port, _heard) = asking("second", "28P01").await;
        let file = temporary("wrong");
        std::fs::write(&file, "first\n").unwrap();
        let connections = connections_to(port, &file, "0").await;
        for _ in 0..5 {
            let refused = connections.acquire().await.unwrap_err();
            assert!(is_away(&refused), "{refused:?}");
        }

        std::fs::write(&file, "second\n").unwrap();
        let signed_in = async {
            while connections.acquire().await.is_err() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let signed_in = timeout(Duration::from_secs(20), signed_in).await;
        signed_in.expect("the command runs again");
        assert_eq!(runs_at_the_end(&file), 2);
    }

    /// Otherwise clients that wait less long than the command takes would end each run.
    #[tokio::test]
    async fn a_run_of_the_command_continues_when_the_caller_leaves() {
        let (port, mut heard) = asking("second", "28P01").await;
        let file = temporary("left");
        std::fs::write(&file, "second\n").unwrap();
        let connections = connections_to(port, &file, "1").await;

        let left = timeout(Duration::from_millis(500), connections.acquire()).await;
        assert!(left.is_err(), "the command is still running");
        assert_eq!(heard.recv().await.unwrap(), "first");
        connections.acquire().await.unwrap();
        assert_eq!(runs_at_the_end(&file), 1);
    }

    #[tokio::test]
    async fn new_connections_use_the_latest_password_also_after_the_host_was_given_up() {
        let (port, mut heard) = asking("", "28P01").await;
        let file = temporary("password");
        let connections = connections_to(port, &file, "0").await;
        let mut password = async || {
            PgConnection::connect_with(&connections.options()).await.unwrap_err();
            heard.recv().await.unwrap()
        };

        let repeating = connections.clone();
        let _renewal = tokio::spawn(async move { repeating.renew_every(Duration::from_millis(20)).await });
        // A command that fails leaves the last password.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(password().await, "first");

        std::fs::write(&file, "second\n").unwrap();
        let renewed = async { while password().await != "second" {} };
        let renewed = timeout(Duration::from_secs(10), renewed).await;
        renewed.expect("the password is renewed");
        connections.give_up();
        assert_eq!(password().await, "second");
        runs_at_the_end(&file);
    }
}
