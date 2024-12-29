use anyhow::Result;
use nix::errno::Errno;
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

pub fn again(res:Result<usize,Errno>)->Result<Option<usize>,Errno> {
    match res {
	Ok(n) => Ok(Some(n)),
	Err(nix::Error::EAGAIN) |
	Err(nix::Error::EINTR) => Ok(None),
	Err(e) => Err(e)
    }
}

pub fn timestamp()->f64 {
    std::time::SystemTime::now()
	.duration_since(std::time::UNIX_EPOCH)
	.map(|d| d.as_secs_f64())
	.unwrap_or(0.0)
}
