use std::{
    ffi::{OsStr, OsString},
    io,
    sync::{Mutex, mpsc},
    time::Duration,
};
use windows_service::{
    define_windows_service,
    service::{
        ServiceControl, ServiceControlAccept, ServiceExitCode, ServiceState, ServiceStatus,
        ServiceType,
    },
    service_control_handler::{self, ServiceControlHandlerResult, ServiceStatusHandle},
    service_dispatcher,
};

define_windows_service!(service_entry, run);

pub(super) fn dispatch(name: &OsStr) -> io::Result<()> {
    service_dispatcher::start(name, service_entry).map_err(io::Error::other)
}

struct Reporter {
    handle: ServiceStatusHandle,
    state: Mutex<ServiceStatus>,
}
impl Reporter {
    fn update(&self, state: ServiceState, code: u32) -> io::Result<()> {
        let mut status = self
            .state
            .lock()
            .map_err(|_| io::Error::other("service status lock poisoned"))?;
        let pending = matches!(
            state,
            ServiceState::StartPending | ServiceState::StopPending
        );
        status.current_state = state;
        status.controls_accepted = if state == ServiceState::Running {
            ServiceControlAccept::STOP | ServiceControlAccept::SHUTDOWN
        } else {
            ServiceControlAccept::empty()
        };
        status.checkpoint = u32::from(pending);
        status.wait_hint = if pending {
            Duration::from_secs(15)
        } else {
            Duration::ZERO
        };
        status.exit_code = ServiceExitCode::Win32(code);
        self.handle
            .set_service_status(status.clone())
            .map_err(io::Error::other)
    }
    fn heartbeat(&self) {
        if let Ok(mut state) = self.state.lock()
            && matches!(
                state.current_state,
                ServiceState::StartPending | ServiceState::StopPending
            )
        {
            state.checkpoint = state.checkpoint.saturating_add(1);
            let _ = self.handle.set_service_status(state.clone());
        }
    }
}
fn run(arguments: Vec<OsString>) {
    let Some(name) = arguments.first() else {
        return;
    };
    let (shutdown, mut stopped) = tokio::sync::watch::channel(false);
    let handler = move |control| match control {
        ServiceControl::Stop | ServiceControl::Shutdown => {
            shutdown.send_replace(true);
            ServiceControlHandlerResult::NoError
        }
        ServiceControl::Interrogate => ServiceControlHandlerResult::NoError,
        _ => ServiceControlHandlerResult::NotImplemented,
    };
    let Ok(handle) = service_control_handler::register(name, handler) else {
        return;
    };
    let reporter = Reporter {
        handle,
        state: Mutex::new(ServiceStatus {
            service_type: ServiceType::OWN_PROCESS,
            current_state: ServiceState::StartPending,
            controls_accepted: ServiceControlAccept::empty(),
            exit_code: ServiceExitCode::Win32(0),
            checkpoint: 1,
            wait_hint: Duration::from_secs(15),
            process_id: None,
        }),
    };
    let (finished, heartbeat) = mpsc::channel::<()>();
    std::thread::scope(|scope| {
        let _ = reporter.update(ServiceState::StartPending, 0);
        let health = &reporter;
        scope.spawn(move || {
            while let Err(mpsc::RecvTimeoutError::Timeout) =
                heartbeat.recv_timeout(Duration::from_secs(3))
            {
                health.heartbeat();
            }
        });
        let result = tokio::runtime::Runtime::new().and_then(|rt| {
            rt.block_on(super::run_server(
                async {
                    let _ = stopped.wait_for(|v| *v).await;
                    let _ = reporter.update(ServiceState::StopPending, 0);
                },
                || reporter.update(ServiceState::Running, 0),
            ))
        });
        let _ = finished.send(());
        let code = result
            .err()
            .map_or(0, |e| e.raw_os_error().map_or(1, |n| n as u32));
        let _ = reporter.update(ServiceState::Stopped, code);
    });
}
