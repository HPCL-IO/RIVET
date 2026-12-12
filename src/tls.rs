use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{io, path::PathBuf};

#[cfg(feature = "server")]
pub(crate) fn load_key(
    path: &std::path::Path,
    password: Option<&[u8]>,
) -> io::Result<PrivateKeyDer<'static>> {
    let pem = zeroize::Zeroizing::new(std::fs::read(path)?);
    key_with_password(&pem, path, password)
}

#[cfg(feature = "server")]
pub(crate) fn key_with_password(
    pem: &[u8],
    path: &std::path::Path,
    password: Option<&[u8]>,
) -> io::Result<PrivateKeyDer<'static>> {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    if !pem.windows(b"ENCRYPTED".len()).any(|w| w == b"ENCRYPTED") {
        return private_key(pem);
    }
    let pass = password
        .filter(|p| !p.is_empty())
        .ok_or_else(|| io::Error::other("encrypted private key requires a passphrase"))?;
    let mut child = Command::new("openssl")
        .arg("pkey")
        .arg("-in")
        .arg(path)
        .args(["-passin", "stdin", "-outform", "DER"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let sent = {
        let mut input = child.stdin.take().unwrap();
        input.write_all(pass).and_then(|()| input.write_all(b"\n"))
    };
    let output = child.wait_with_output()?;
    sent?;
    if !output.status.success() {
        return Err(io::Error::other("unable to decrypt private key"));
    }
    PrivateKeyDer::try_from(output.stdout).map_err(io::Error::other)
}

#[derive(Clone)]
pub struct Identity {
    pub certificate: PathBuf,
    pub private_key: PathBuf,
}

pub(crate) fn certificates(pem: &[u8]) -> io::Result<Vec<CertificateDer<'static>>> {
    let chain = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| io::Error::other("invalid PEM certificate"))?;
    if chain.is_empty() {
        return Err(io::Error::other("missing PEM certificate"));
    }
    Ok(chain)
}

pub(crate) fn private_key(pem: &[u8]) -> io::Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_slice(pem).map_err(|_| io::Error::other("invalid PEM private key"))
}

pub(crate) fn roots(pem: &[u8]) -> io::Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for cert in certificates(pem)? {
        roots.add(cert).map_err(io::Error::other)?;
    }
    Ok(roots)
}
