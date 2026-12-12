use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{io, path::PathBuf};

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
