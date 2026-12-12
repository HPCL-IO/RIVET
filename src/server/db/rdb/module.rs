use super::*;
pub(super) fn uint(w: &mut impl Write, n: u64) -> io::Result<()> {
    w.write_all(&[2])?;
    if n > u32::MAX as u64 {
        w.write_all(&[129])?;
        w.write_all(&n.to_be_bytes())
    } else {
        write_len(w, n as usize)
    }
}
pub(super) fn bytes(w: &mut impl Write, b: &[u8]) -> io::Result<()> {
    w.write_all(&[5])?;
    write_string(w, b)
}
pub(super) fn double(w: &mut impl Write, v: f64) -> io::Result<()> {
    w.write_all(&[4])?;
    w.write_all(&v.to_le_bytes())
}
pub(super) fn ty(r: &mut Reader<impl Read>, expected: u8) -> io::Result<()> {
    if r.byte()? != expected {
        Err(invalid("wrong Redis module field type"))
    } else {
        Ok(())
    }
}
pub(super) fn u(r: &mut Reader<impl Read>) -> io::Result<u64> {
    ty(r, 2)?;
    Ok(r.len()? as u64)
}
pub(super) fn b(r: &mut Reader<impl Read>) -> io::Result<Bytes> {
    ty(r, 5)?;
    r.string()
}
pub(super) fn f(r: &mut Reader<impl Read>) -> io::Result<f64> {
    ty(r, 4)?;
    Ok(f64::from_le_bytes(r.fixed()?))
}
