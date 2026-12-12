use super::{BTreeMap, Bytes, Error, Linker, MAX_MEMORY, Op};
use crate::server::{acl, tenants};
use std::{net::SocketAddr, sync::Arc};
use wasmi::{Caller, Memory, StoreLimits, StoreLimitsBuilder};

pub(super) struct Authority {
    pub acl: Arc<acl::Registry>,
    pub rate: Option<Arc<tenants::Rate>>,
    pub user: Bytes,
    pub addr: SocketAddr,
    pub write: bool,
}
pub(super) struct Host {
    pub limits: StoreLimits,
    pub authority: Option<Authority>,
    pub keys: Vec<Bytes>,
    pub args: Vec<Bytes>,
    pub values: BTreeMap<Bytes, Result<Option<Bytes>, &'static str>>,
    pub effects: Vec<(Bytes, Option<Bytes>)>,
    pub reply: Option<Bytes>,
    remaining: usize,
    calls: usize,
}
impl Host {
    pub fn new(memory: usize) -> Self {
        let transfer = (memory / 5).min(4 * 1024 * 1024);
        Self {
            limits: StoreLimitsBuilder::new()
                .memory_size((memory - transfer).min(MAX_MEMORY))
                .memories(1)
                .tables(1)
                .table_elements(4096)
                .instances(1)
                .trap_on_grow_failure(true)
                .build(),
            authority: None,
            keys: Vec::new(),
            args: Vec::new(),
            values: BTreeMap::new(),
            effects: Vec::new(),
            reply: None,
            remaining: transfer,
            calls: 0,
        }
    }
    fn call(&mut self) -> Result<(), Error> {
        self.calls += 1;
        if self.calls > 4096 {
            return Err(Error::new("host call limit exceeded"));
        }
        if let Some(rate) = self.authority.as_ref().and_then(|a| a.rate.as_ref()) {
            rate.take().map_err(Error::new)?;
        }
        Ok(())
    }
    fn charge(&mut self, n: usize) -> Result<(), Error> {
        self.remaining = self
            .remaining
            .checked_sub(n)
            .ok_or_else(|| Error::new("host transfer limit exceeded"))?;
        Ok(())
    }
    fn authorize(&self, index: i32, op: Op) -> Result<Bytes, Error> {
        let key = self
            .keys
            .get(index as usize)
            .ok_or_else(|| Error::new("invalid key index"))?;
        let authority = self
            .authority
            .as_ref()
            .ok_or_else(|| Error::new("missing invocation"))?;
        if op != Op::Get && !authority.write {
            return Err(Error::new("read-only WebAssembly function"));
        }
        authority
            .acl
            .check(
                &authority.user,
                op,
                std::slice::from_ref(key),
                "wasm",
                authority.addr,
            )
            .map_err(Error::new)?;
        Ok(key.clone())
    }
}

fn memory(ctx: &Caller<'_, Host>) -> Result<Memory, Error> {
    ctx.get_export("memory")
        .and_then(|e| e.into_memory())
        .ok_or_else(|| Error::new("missing memory"))
}
fn input(ctx: &mut Caller<'_, Host>, ptr: i32, size: i32) -> Result<Bytes, Error> {
    let len = usize::try_from(size).map_err(|_| Error::new("invalid input length"))?;
    ctx.data_mut().charge(len)?;
    let ptr = ptr as u32 as usize;
    let mem = memory(ctx)?;
    let slice = mem
        .data(&*ctx)
        .get(ptr..)
        .and_then(|tail| tail.get(..len))
        .ok_or_else(|| Error::new("input outside memory"))?;
    Ok(Bytes::copy_from_slice(slice))
}
fn read(
    mut ctx: Caller<'_, Host>,
    kind: i32,
    index: i32,
    ptr: i32,
    capacity: i32,
) -> Result<i32, Error> {
    ctx.data_mut().call()?;
    let h = ctx.data();
    let value = match kind {
        0 => h.args.get(index as usize).cloned(),
        1 => h.keys.get(index as usize).cloned(),
        2 => {
            let key = h.authorize(index, Op::Get)?;
            h.values
                .get(&key)
                .cloned()
                .unwrap_or(Ok(None))
                .map_err(Error::new)?
        }
        _ => return Err(Error::new("invalid input kind")),
    };
    let Some(value) = value else {
        return Ok(-1);
    };
    let capacity = usize::try_from(capacity).map_err(|_| Error::new("negative capacity"))?;
    if capacity != 0 {
        let len = capacity.min(value.len());
        ctx.data_mut().charge(len)?;
        memory(&ctx)?.write(&mut ctx, ptr as u32 as usize, &value[..len])?;
    }
    i32::try_from(value.len()).map_err(|_| Error::new("value too large"))
}
fn set(mut ctx: Caller<'_, Host>, index: i32, ptr: i32, len: i32) -> Result<(), Error> {
    ctx.data_mut().call()?;
    let key = ctx.data().authorize(index, Op::Set)?;
    let value = input(&mut ctx, ptr, len)?;
    let h = ctx.data_mut();
    h.values.insert(key.clone(), Ok(Some(value.clone())));
    h.effects.push((key, Some(value)));
    Ok(())
}
fn remove(mut ctx: Caller<'_, Host>, index: i32) -> Result<(), Error> {
    ctx.data_mut().call()?;
    let key = ctx.data().authorize(index, Op::Del)?;
    let h = ctx.data_mut();
    h.values.insert(key.clone(), Ok(None));
    h.effects.push((key, None));
    Ok(())
}
fn respond(mut ctx: Caller<'_, Host>, ptr: i32, len: i32) -> Result<(), Error> {
    ctx.data_mut().call()?;
    ctx.data_mut().reply = Some(input(&mut ctx, ptr, len)?);
    Ok(())
}
pub(super) fn link(linker: &mut Linker<Host>) -> Result<(), Error> {
    linker.func_wrap("rivet", "read", read)?;
    linker.func_wrap("rivet", "set", set)?;
    linker.func_wrap("rivet", "remove", remove)?;
    linker.func_wrap("rivet", "respond", respond)?;
    Ok(())
}
