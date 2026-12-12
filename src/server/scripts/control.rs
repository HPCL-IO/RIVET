use super::{Op, Reply};
use bytes::Bytes;
use parking_lot::Mutex;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    time::Instant,
};

pub(in crate::server) const IDLE: &str = "NOTBUSY No scripts in execution right now.";
const CLEAN: u8 = 0;
const WRITTEN: u8 = 1;
const KILLED: u8 = 2;

struct Job {
    op: Op,
    args: Vec<Bytes>,
    start: Instant,
    state: Arc<AtomicU8>,
}

#[derive(Default)]
pub(in crate::server) struct Running {
    job: Mutex<Option<Job>>,
    threshold_ms: AtomicU64,
    catalog_counts: Mutex<(usize, usize)>,
}

pub(super) struct Execution<'a> {
    owner: &'a Running,
    state: Arc<AtomicU8>,
}

impl Running {
    pub(in crate::server) fn set_threshold(&self, ms: u64) {
        self.threshold_ms.store(ms, Ordering::Relaxed);
    }
    pub(in crate::server) fn busy(&self) -> bool {
        let threshold = self.threshold_ms.load(Ordering::Relaxed);
        threshold != 0
            && self
                .job
                .lock()
                .as_ref()
                .is_some_and(|j| j.start.elapsed().as_millis() >= u128::from(threshold))
    }
    pub(super) fn start(&self, op: Op, args: &[Bytes]) -> Execution<'_> {
        let state = Arc::new(AtomicU8::new(CLEAN));
        *self.job.lock() = Some(Job {
            op,
            args: args.to_vec(),
            start: Instant::now(),
            state: state.clone(),
        });
        Execution { owner: self, state }
    }
    pub(in crate::server) fn kill(&self, command: Op) -> Reply {
        let job = self.job.lock();
        let Some(job) = &*job else {
            return Reply::error(IDLE);
        };
        let function = matches!(job.op, Op::Fcall | Op::FcallRo);
        if function != (command == Op::Function) {
            return Reply::error(if function {
                "BUSY A function is running. Use FUNCTION KILL."
            } else {
                "BUSY A script is running. Use SCRIPT KILL."
            });
        }
        if job
            .state
            .compare_exchange(CLEAN, KILLED, Ordering::AcqRel, Ordering::Acquire)
            == Err(WRITTEN)
        {
            return Reply::error("UNKILLABLE The script has already executed write commands.");
        }
        Reply::ok()
    }
    pub(in crate::server) fn catalog(&self, libraries: usize, functions: usize) {
        *self.catalog_counts.lock() = (libraries, functions);
    }
    pub(in crate::server) fn stats(&self) -> Reply {
        let (libraries, functions) = *self.catalog_counts.lock();
        let totals = Reply::Map(vec![
            (Reply::text("libraries_count"), Reply::Int(libraries as i64)),
            (Reply::text("functions_count"), Reply::Int(functions as i64)),
        ]);
        Reply::Map(vec![
            (Reply::text("running_script"), self.description()),
            (
                Reply::text("engines"),
                Reply::Map(vec![(Reply::text("LUA"), totals)]),
            ),
        ])
    }
    fn description(&self) -> Reply {
        let guard = self.job.lock();
        let Some(job) = &*guard else {
            return Reply::Null;
        };
        let mut command = vec![Reply::Bulk(job.op.name().to_ascii_lowercase().into())];
        command.extend(job.args.iter().cloned().map(Reply::Bulk));
        Reply::Map(vec![
            (Reply::text("name"), Reply::Bulk(job.args[0].clone())),
            (Reply::text("command"), Reply::Array(command)),
            (
                Reply::text("duration_ms"),
                Reply::Int(job.start.elapsed().as_millis() as i64),
            ),
        ])
    }
}

impl Execution<'_> {
    pub(super) fn finish(&self) -> mlua::Result<()> {
        let mut job = self.owner.job.lock();
        job.take();
        if Self::killed(&self.state) {
            return Err(mlua::Error::runtime("Script killed by user"));
        }
        Ok(())
    }
    pub(super) fn state(&self) -> Arc<AtomicU8> {
        self.state.clone()
    }
    pub(super) fn before_write(&self) -> mlua::Result<()> {
        if self.state.load(Ordering::Acquire) == WRITTEN {
            return Ok(());
        }
        if self
            .state
            .compare_exchange(CLEAN, WRITTEN, Ordering::AcqRel, Ordering::Acquire)
            == Err(KILLED)
        {
            return Err(mlua::Error::runtime("Script killed by user"));
        }
        Ok(())
    }
    pub(super) fn killed(state: &AtomicU8) -> bool {
        state.load(Ordering::Acquire) == KILLED
    }
}

impl Drop for Execution<'_> {
    fn drop(&mut self) {
        self.owner.job.lock().take();
    }
}
