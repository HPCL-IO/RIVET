#[path = "native/checkpoint.rs"]
mod checkpoint;
#[path = "native/config.rs"]
mod config;
#[path = "native/disk.rs"]
mod disk;
#[path = "native/session.rs"]
mod session;
#[path = "native/topology.rs"]
mod topology;
#[path = "native/worker.rs"]
mod worker;

use config::Config;
use std::{io, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, watch},
    task::JoinSet,
    time::timeout,
};
use worker::Workers;

#[cfg(unix)]
fn shutdown() -> io::Result<impl Future<Output = io::Result<()>>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! { _ = interrupt.recv() => Ok(()), _ = terminate.recv() => Ok(()) }
    })
}
#[cfg(windows)]
fn shutdown() -> io::Result<impl Future<Output = io::Result<()>>> {
    let mut stop = tokio::signal::windows::ctrl_break()?;
    let mut interrupt = tokio::signal::windows::ctrl_c()?;
    Ok(async move {
        tokio::select! { _ = interrupt.recv() => Ok(()), _ = stop.recv() => Ok(()) }
    })
}
#[cfg(not(any(windows, unix)))]
fn shutdown() -> io::Result<impl Future<Output = io::Result<()>>> {
    Ok(tokio::signal::ctrl_c())
}

async fn serve(cfg: Config) -> io::Result<()> {
    let plan = topology::Plan::discover(cfg.workers, cfg.policy)?;
    let cfg = Arc::new(cfg);
    let socket = TcpListener::bind(cfg.addr).await?;
    let address = socket.local_addr()?;
    let (router, mut workers) = Workers::start(plan, &cfg)?;
    let limits = session::Limits::new(&cfg);
    let clients = Arc::new(Semaphore::new(cfg.clients));
    let (stop, quit) = watch::channel(false);
    let mut sessions = JoinSet::new();
    let signal = shutdown()?;
    tokio::pin!(signal);
    eprintln!(
        "RIVET native {} ready on {address}",
        env!("CARGO_PKG_VERSION")
    );
    let result = loop {
        tokio::select! {
            biased;
            result=&mut signal=>break result,
            worker=workers.stopped()=>break Err(io::Error::other(format!("partition worker stopped: {worker:?}"))),
            Some(result)=sessions.join_next(), if !sessions.is_empty()=>{
                if let Err(error)=result && error.is_panic(){break Err(io::Error::other(error))}
            }
            next=socket.accept()=>{
                let (stream,_)=match next{
                    Ok(next)=>next,
                    Err(error) if error.kind()==io::ErrorKind::ConnectionAborted=>continue,
                    Err(error)=>break Err(error),
                };
                if let Ok(slot)=clients.clone().try_acquire_owned(){
                    let (router,cfg,quit,limits)=(router.clone(),Arc::clone(&cfg),quit.clone(),limits.clone());
                    sessions.spawn(async move {
                        let _slot=slot;
                        session::run(stream,router,cfg,limits,quit).await
                    });
                }
            }
        }
    };
    drop(socket);
    stop.send_replace(true);
    let grace = cfg.deadline.min(Duration::from_secs(30));
    if timeout(grace, async {
        while sessions.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        sessions.shutdown().await;
    }
    drop(router);
    workers.join()?;
    result
}

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    if let Some(flag) = args.next() {
        if args.next().is_some() {
            return Err(io::Error::other("expected --version or --help"));
        }
        match flag.as_str() {
            "--version" | "-V" => println!("rivet-native {}", env!("CARGO_PKG_VERSION")),
            "--help" | "-h" => println!(
                "rivet-native [--version]\nConfigure the listener with RIVET_NATIVE_BIND, RIVET_NATIVE_NUMA and RIVET_NATIVE_WORKERS. See NATIVE.md for the full configuration."
            ),
            _ => return Err(io::Error::other("expected --version or --help")),
        }
        return Ok(());
    }
    let cfg = Config::load()?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(serve(cfg))
}
