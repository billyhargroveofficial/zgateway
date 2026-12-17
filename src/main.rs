use std::fs::{self, OpenOptions};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::sync::Arc;

use clap::Parser;
use tokio::net::UnixListener;
use tokio::sync::watch;

use zgateway::config::{Cli, Config};
use zgateway::inbox::Inbox;
use zgateway::receiver::Receiver;
use zgateway::server::serve_unix;

fn acquire_flock(path: &std::path::Path) -> Result<fs::File, String> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(path)
        .map_err(|e| format!("failed to open lock file '{}': {e}", path.display()))?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        return Err(format!(
            "failed to acquire exclusive lock on '{}': {err}",
            path.display()
        ));
    }
    Ok(file)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    unsafe {
        libc::umask(0o077);
    }

    let cli = Cli::parse();
    let config = match Config::from_cli(cli) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("zgateway config error: {e}");
            std::process::exit(2);
        }
    };

    if let Err(e) = fs::create_dir_all(&config.state_dir) {
        eprintln!(
            "zgateway failed to create state dir '{}': {e}",
            config.state_dir.display()
        );
        std::process::exit(1);
    }
    let _ = fs::set_permissions(&config.state_dir, fs::Permissions::from_mode(0o700));

    if let Some(parent) = config.socket.parent() {
        if !parent.as_os_str().is_empty() {
            if let Err(e) = fs::create_dir_all(parent) {
                eprintln!(
                    "zgateway failed to create socket parent dir '{}': {e}",
                    parent.display()
                );
                std::process::exit(1);
            }
        }
    }

    let _lock_file = match acquire_flock(&config.lock_path()) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("zgateway: {e}");
            std::process::exit(1);
        }
    };

    if config.socket.exists() {
        if let Err(e) = fs::remove_file(&config.socket) {
            eprintln!(
                "zgateway failed to remove stale socket '{}': {e}",
                config.socket.display()
            );
            std::process::exit(1);
        }
    }

    let listener = match UnixListener::bind(&config.socket) {
        Ok(l) => l,
        Err(e) => {
            eprintln!(
                "zgateway failed to bind Unix socket '{}': {e}",
                config.socket.display()
            );
            std::process::exit(1);
        }
    };
    if let Err(e) = fs::set_permissions(&config.socket, fs::Permissions::from_mode(0o600)) {
        eprintln!(
            "zgateway failed to chmod socket '{}': {e}",
            config.socket.display()
        );
        std::process::exit(1);
    }

    let inbox = match Inbox::open(&config.cursor_db_path()) {
        Ok(i) => i,
        Err(e) => {
            eprintln!(
                "zgateway failed to open cursor database '{}': {e}",
                config.cursor_db_path().display()
            );
            std::process::exit(1);
        }
    };

    let socket_path = config.socket.clone();
    let receiver = match Receiver::new(config, inbox) {
        Ok(r) => Arc::new(r),
        Err(e) => {
            eprintln!("zgateway failed to initialize receiver: {e}");
            std::process::exit(1);
        }
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let probe_task = tokio::spawn(Arc::clone(&receiver).run_probe_loop(shutdown_rx.clone()));
    let direct_task = tokio::spawn(Arc::clone(&receiver).run_direct_loop(shutdown_rx.clone()));
    let server_task = tokio::spawn(serve_unix(listener, Arc::clone(&receiver), shutdown_rx));

    wait_for_shutdown().await;
    let _ = shutdown_tx.send(true);

    let _ = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let _ = server_task.await;
        let _ = probe_task.await;
        let _ = direct_task.await;
    })
    .await;

    let _ = fs::remove_file(&socket_path);
}

async fn wait_for_shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
