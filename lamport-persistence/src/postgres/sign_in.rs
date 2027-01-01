//! How a node signs in to PostgreSQL.
//!
//! The driver can't run code before it signs in. So the output of a password command is part of the options of the
//! pool, and a task replaces it there.

use std::process::{Output, Stdio};
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgSslMode};
use tokio::process::Command;

use crate::postgres::connections::Connections;
use crate::{DatabaseError, Error, Password, PostgresServer, Result, TlsMode};

/// How often a password command runs. Tokens of the cloud providers are valid for at least 15 minutes, so that one
/// failure and the next attempts fit in.
pub(crate) const RENEWAL: Duration = Duration::from_mins(5);

/// How long a node waits after a password command failed.
const RETRY: Duration = Duration::from_secs(30);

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

/// Runs the password command every `interval`, and uses each password for new connections. Never returns.
pub(super) async fn renew(connections: Connections, program: String, args: Vec<String>, interval: Duration) {
    let mut wait = interval;
    loop {
        tokio::time::sleep(wait).await;
        wait = match printed(&program, &args, COMMAND_TIMEOUT).await {
            Ok(password) => {
                connections.sign_in_with(&password);
                interval
            }
            Err(error) => {
                tracing::warn!(name: "store.password.failed", "{error}. New connections use the last password");
                RETRY.min(interval)
            }
        };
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
    use tokio::time::timeout;

    use super::{options, printed, renew};
    use crate::postgres::connections::Connections;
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

    /// Accepts connections, asks each for its password, and refuses it. Returns the passwords.
    async fn asking() -> (u16, tokio::sync::mpsc::UnboundedReceiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (hearing, heard) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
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
                hearing.send(String::from_utf8(password).unwrap()).unwrap();
            }
        });
        (port, heard)
    }

    #[tokio::test]
    async fn new_connections_use_the_latest_password_also_after_the_host_was_given_up() {
        let (port, mut heard) = asking().await;
        let file = temporary("password");
        std::fs::write(&file, "first\n").unwrap();
        let (program, args) = ("cat".to_owned(), vec![file.clone()]);
        let server = PostgresServer {
            host: "127.0.0.1".to_owned(),
            port,
            password: Password::Command {
                program: program.clone(),
                args: args.clone(),
            },
            tls: Tls {
                mode: TlsMode::Disable,
                ..Tls::default()
            },
            ..PostgresServer::default()
        };
        let pool = PgPoolOptions::new().connect_lazy_with(options(&server).await.unwrap());
        let connections = Connections::new(pool);
        let mut password = async || {
            PgConnection::connect_with(&connections.options()).await.unwrap_err();
            heard.recv().await.unwrap()
        };
        assert_eq!(password().await, "first");

        let _renewal = tokio::spawn(renew(connections.clone(), program, args, Duration::from_millis(20)));
        // A command that fails leaves the last password.
        std::fs::remove_file(&file).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(password().await, "first");

        std::fs::write(&file, "second\n").unwrap();
        let renewed = async { while password().await != "second" {} };
        timeout(Duration::from_secs(10), renewed)
            .await
            .expect("the password is renewed");
        connections.give_up();
        assert_eq!(password().await, "second");
        std::fs::remove_file(&file).unwrap();
    }
}
