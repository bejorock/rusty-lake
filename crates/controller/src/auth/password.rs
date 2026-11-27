//! Password verifiers for the operator-managed login file. No plaintext is stored.
use std::{collections::HashMap, io::Read, num::NonZeroU32, path::Path};

use base64::{engine::general_purpose::STANDARD, Engine};
use ring::{
    pbkdf2,
    rand::{SecureRandom, SystemRandom},
};

const ITERATIONS: NonZeroU32 = NonZeroU32::new(600_000).unwrap();
/// Maximum UTF-8 password length in bytes.
pub const MAX_PASSWORD: usize = 1024;
const MAX_USERS_FILE: u64 = 128 * 1024;

pub(crate) struct Verifier {
    salt: [u8; 16],
    digest: [u8; 32],
}

impl Verifier {
    pub(super) fn parse(encoded: &str) -> anyhow::Result<Self> {
        let (salt, digest) = encoded.split_once(':').ok_or_else(invalid)?;
        Ok(Self {
            salt: STANDARD
                .decode(salt)
                .ok()
                .and_then(|b| b.try_into().ok())
                .ok_or_else(invalid)?,
            digest: STANDARD
                .decode(digest)
                .ok()
                .and_then(|b| b.try_into().ok())
                .ok_or_else(invalid)?,
        })
    }

    pub(super) fn verify(&self, password: &[u8]) -> bool {
        pbkdf2::verify(
            pbkdf2::PBKDF2_HMAC_SHA256,
            ITERATIONS,
            &self.salt,
            password,
            &self.digest,
        )
        .is_ok()
    }

    pub(crate) fn derive(password: &[u8]) -> anyhow::Result<Self> {
        let mut salt = [0; 16];
        SystemRandom::new()
            .fill(&mut salt)
            .map_err(|_| anyhow::anyhow!("Cannot generate verifier salt"))?;
        let mut digest = [0; 32];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            ITERATIONS,
            &salt,
            password,
            &mut digest,
        );
        Ok(Self { salt, digest })
    }

    pub(crate) fn encode(&self) -> String {
        format!(
            "{}:{}",
            STANDARD.encode(self.salt),
            STANDARD.encode(self.digest)
        )
    }
}

fn invalid() -> anyhow::Error {
    anyhow::anyhow!("Invalid auth user file: expected unique username and base64 salt:digest verifier on each line")
}

pub(super) fn load(path: &Path) -> anyhow::Result<HashMap<String, Verifier>> {
    let file = std::fs::File::open(path)?;
    let metadata = file.metadata()?;
    anyhow::ensure!(metadata.is_file(), "Auth user file must be a regular file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        anyhow::ensure!(
            metadata.permissions().mode() & 0o077 == 0,
            "Auth user file must not be accessible to group or other users (chmod 600)"
        );
    }
    let mut bytes = String::new();
    file.take(MAX_USERS_FILE + 1).read_to_string(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() as u64 <= MAX_USERS_FILE,
        "Auth user file is too large"
    );
    let mut users = HashMap::new();
    for line in bytes.lines().map(str::trim).filter(|line| !line.is_empty()) {
        let (name, verifier) = line.split_once(' ').ok_or_else(invalid)?;
        if !valid_username(name) || users.contains_key(name) {
            return Err(invalid());
        }
        users.insert(name.to_owned(), Verifier::parse(verifier)?);
    }
    anyhow::ensure!(!users.is_empty(), "Auth user file contains no users");
    Ok(users)
}

pub(crate) fn valid_username(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

pub(crate) fn validate_operator_password(password: &[u8]) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=MAX_PASSWORD).contains(&password.len()) && std::str::from_utf8(password).is_ok(),
        "Read a nonempty UTF-8 password (at most {MAX_PASSWORD} bytes) on stdin"
    );
    Ok(())
}
