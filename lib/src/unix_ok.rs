use anyhow::{
    anyhow,
    Result
};
use std::mem::transmute;
use libc::c_int;

pub trait UnixOk : Sized {
    fn unix_ok(self)->Result<Self>;
}

impl UnixOk for c_int {
    fn unix_ok(self)->Result<c_int> {
	if self < 0 {
	    unix_error()
	} else {
	    Ok(self)
	}
    }
}

impl UnixOk for isize {
    fn unix_ok(self)->Result<isize> {
	if self < 0 {
	    unix_error()
	} else {
	    Ok(self)
	}
    }
}

fn unix_error<T>()->Result<T> {
    let err = unsafe { *libc::__errno_location() };
    let mut buf = [0_u8;256];
    unsafe { libc::strerror_r(err,
			      transmute::<*mut u8,*mut i8>(buf.as_mut_ptr()),
			      buf.len()) };
    let msg = String::from_utf8_lossy(&buf[..]);
    Err(anyhow!("Unix error {}: {}",err,msg))
}
