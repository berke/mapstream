use anyhow::Result;
use std::{
    fs::File,
    io::Read
};

pub fn random_u64()->Result<u64> {
    let mut fd = File::open("/dev/urandom")?;
    let mut x = [0;8];
    fd.read_exact(&mut x[..])?;
    Ok(u64::from_le_bytes(x))
}
