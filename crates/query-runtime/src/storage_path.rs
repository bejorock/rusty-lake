//! Canonical names for read-only files on the configured object storage service.

use std::{error::Error, fmt, str::FromStr};

/// A single S3-compatible object, not a glob, directory, or service endpoint.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct StorageObject {
    bucket: String,
    key: String,
}

/// A whole bucket or a slash-terminated key prefix within that bucket.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoragePrefix {
    bucket: String,
    prefix: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidStoragePath;

impl fmt::Display for InvalidStoragePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Expected a canonical s3://bucket/key or s3://bucket/prefix/ path")
    }
}

impl Error for InvalidStoragePath {}

impl StorageObject {
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn key(&self) -> &str {
        &self.key
    }
}

impl StoragePrefix {
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Empty for a bucket grant; otherwise ends with a slash.
    pub fn key_prefix(&self) -> &str {
        &self.prefix
    }

    pub fn contains(&self, object: &StorageObject) -> bool {
        self.bucket == object.bucket && object.key.starts_with(&self.prefix)
    }
}

impl fmt::Display for StorageObject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s3://{}/{}", self.bucket, self.key)
    }
}

impl fmt::Display for StoragePrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "s3://{}/{}", self.bucket, self.prefix)
    }
}

impl FromStr for StorageObject {
    type Err = InvalidStoragePath;

    fn from_str(uri: &str) -> Result<Self, Self::Err> {
        let (bucket, key) = split(uri)?;
        if !valid_key(key) {
            return Err(InvalidStoragePath);
        }
        Ok(Self {
            bucket: bucket.into(),
            key: key.into(),
        })
    }
}

impl FromStr for StoragePrefix {
    type Err = InvalidStoragePath;

    fn from_str(uri: &str) -> Result<Self, Self::Err> {
        let (bucket, prefix) = split(uri)?;
        if !prefix.is_empty()
            && !(prefix.len() < 1024 && prefix.strip_suffix('/').is_some_and(valid_key))
        {
            return Err(InvalidStoragePath);
        }
        Ok(Self {
            bucket: bucket.into(),
            prefix: prefix.into(),
        })
    }
}

fn split(uri: &str) -> Result<(&str, &str), InvalidStoragePath> {
    let (bucket, key) = uri
        .strip_prefix("s3://")
        .and_then(|path| path.split_once('/'))
        .ok_or(InvalidStoragePath)?;
    let alnum = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    if !(3..=63).contains(&bucket.len())
        || bucket.parse::<std::net::Ipv4Addr>().is_ok()
        || !bucket.split('.').all(|label| {
            label.bytes().next().is_some_and(alnum)
                && label.bytes().last().is_some_and(alnum)
                && label.bytes().all(|c| alnum(c) || c == b'-')
        })
    {
        return Err(InvalidStoragePath);
    }
    Ok((bucket, key))
}

fn valid_key(key: &str) -> bool {
    key.len() <= 1024
        && key.split('/').all(|segment| {
            !matches!(segment, "" | "." | "..")
                && segment
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.' | b'~'))
        })
}

#[cfg(test)]
mod tests {
    use super::{StorageObject, StoragePrefix};

    #[test]
    fn a_bucket_or_folder_grant_has_an_exact_boundary() {
        let root: StoragePrefix = "s3://acme-files/".parse().unwrap();
        let sales: StoragePrefix = "s3://acme-files/sales/2026/".parse().unwrap();
        for (uri, in_bucket, in_sales) in [
            (
                "s3://acme-files/sales/2026/march/orders.parquet",
                true,
                true,
            ),
            ("s3://acme-files/sales/2026/orders.csv", true, true),
            ("s3://acme-files/sales/2026-archive/orders.csv", true, false),
            ("s3://acme-files/sales/2026.csv", true, false),
            ("s3://acme-files/sales/2025/orders.csv", true, false),
            (
                "s3://acme-files-private/sales/2026/orders.csv",
                false,
                false,
            ),
        ] {
            let file = uri.parse::<StorageObject>().unwrap();
            assert_eq!(file.to_string(), uri);
            assert_eq!(root.contains(&file), in_bucket);
            assert_eq!(sales.contains(&file), in_sales);
        }
        assert_eq!(sales.to_string(), "s3://acme-files/sales/2026/");
    }

    #[test]
    fn reject_names_that_could_address_a_different_resource() {
        for uri in [
            "file:///tmp/orders.csv",
            "/tmp/orders.csv",
            "https://acme-files/sales/orders.csv",
            "s3://username@acme-files/sales/orders.csv",
            "s3://acme-files:9000/sales/orders.csv",
            "s3://acme-files/sales/../finance/orders.csv",
            "s3://acme-files/sales/%2e%2e/finance/orders.csv",
            "s3://acme-files/sales%2F2026/orders.csv",
            "s3://acme-files/sales//orders.csv",
            "s3://acme-files/sales\\orders.csv",
            "s3://acme-files/sales/orders.csv?versionId=previous",
            "s3://acme-files/sales/orders.csv#fragment",
            "s3://acme-files/sales/*.csv",
            "s3://acme-files/sales/",
            "s3://acme-files/",
            "s3://acme-files",
        ] {
            assert!(uri.parse::<StorageObject>().is_err(), "{uri}");
        }
        for uri in [
            "s3://acme-files",
            "s3://acme-files/sales",
            "s3://acme-files/sales/../finance/",
            "s3://acme-files/sales%2F/",
            "s3://acme-files//",
        ] {
            assert!(uri.parse::<StoragePrefix>().is_err(), "{uri}");
        }
    }
}
