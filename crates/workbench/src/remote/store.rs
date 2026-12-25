//! This Mac's identity and the phones its owner paired with it.
//!
//! The list here decides who is admitted. The server can only shorten it.
use std::path::{Path, PathBuf};

use pi_rs::{Error, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Client {
    pub id: String,
    pub label: String,
    pub public_key: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Host {
    /// Set once the server knows this Mac.
    pub id: Option<String>,
    pub label: String,
    pub tenant: String,
    private_key: String,
    pub public_key: String,
    pub clients: Vec<Client>,
}

impl Host {
    pub fn new(label: String, tenant: String) -> Result<Self> {
        let pair = super::cipher::generate()?;
        Ok(Self {
            id: None,
            label,
            tenant,
            private_key: super::cipher::hex(&pair.private),
            public_key: super::cipher::hex(&pair.public),
            clients: Vec::new(),
        })
    }

    pub fn private(&self) -> Result<[u8; 32]> {
        super::cipher::parse_key(&self.private_key)
            .ok_or_else(|| Error::Config("the remote device key is damaged".into()))
    }

    pub fn client(&self, public_key: &str) -> Option<&Client> {
        self.clients
            .iter()
            .find(|client| client.public_key == public_key)
    }
}

pub(super) fn directory() -> PathBuf {
    crate::config::agent_dir().join("remote")
}

pub(super) fn load(directory: &Path) -> Result<Option<Host>> {
    match std::fs::read(directory.join("host.json")) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| Error::Config("the remote device file is damaged".into())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The key sits next to pi-rs's provider credentials with the same protection:
/// readable by its owner only. Keychain access would ask again after every
/// update of the unsigned executable, while nobody is at the Mac.
pub(super) fn save(directory: &Path, host: &Host) -> Result<()> {
    prepare(directory)?;
    let mut file = tempfile::Builder::new().prefix(".host").tempfile_in(directory)?;
    serde_json::to_writer(&mut file, host)?;
    file.as_file().sync_all()?;
    file.persist(directory.join("host.json"))
        .map_err(|error| Error::Io(error.error))?;
    Ok(())
}

pub(super) fn prepare(directory: &Path) -> Result<()> {
    std::fs::create_dir_all(directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_key_file_is_private_and_round_trips() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("remote");
        assert!(load(&directory).unwrap().is_none());
        let mut host = Host::new("Mac".into(), "tn_1".into()).unwrap();
        host.clients.push(Client {
            id: "rhp_1".into(),
            label: "iPhone".into(),
            public_key: "a".repeat(64),
        });
        save(&directory, &host).unwrap();
        let read = load(&directory).unwrap().unwrap();
        assert_eq!(read.private().unwrap(), host.private().unwrap());
        assert!(read.client(&"a".repeat(64)).is_some());
        assert!(read.client(&"b".repeat(64)).is_none());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |path: &Path| path.metadata().unwrap().permissions().mode() & 0o777;
            assert_eq!(mode(&directory), 0o700);
            assert_eq!(mode(&directory.join("host.json")), 0o600);
        }
        std::fs::write(directory.join("host.json"), "{").unwrap();
        assert!(load(&directory).is_err());
    }
}
