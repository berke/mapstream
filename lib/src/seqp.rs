use anyhow::{
    anyhow,
    Result
};
use std::{
    mem::transmute,
    os::fd::{
	AsFd,
	AsRawFd,
	FromRawFd,
	OwnedFd,
    },
    path::Path,
    ptr,
};
use libc::{
    c_int,
    c_void
};
use nix::sys::epoll as nse;
use nix::fcntl as nfc;
use nse::{
    Epoll,
    EpollCreateFlags,
    EpollEvent,
    EpollFlags,
    EpollOp,
};
use serde::{
    Serialize,
    Deserialize
};
use log::info;
use crate::{
    unix_ok::UnixOk
};

pub struct Listener {
    ep:Epoll,
    fd:OwnedFd,
}

pub struct Connection {
    fd:OwnedFd,
    buf:Vec<u8>,
}

pub trait SendSerialized {
    fn send<T:Serialize>(&mut self,data:&T)->Result<()>;
}

pub trait RecvSerialized {
    fn recv<T:for<'de> Deserialize<'de>>(&mut self)->Result<Option<T>>;
}

fn make_sun<P:AsRef<Path>>(path:P)->libc::sockaddr_un {
    const N : usize = 108;
    let path = path.as_ref().as_os_str();
    let path = path.as_encoded_bytes();
    let mut sun_path = [0;N];
    let m = (N - 1).min(path.len());
    for i in 0..m {
	sun_path[i] = path[i] as i8;
    }
    sun_path[m] = 0;

    libc::sockaddr_un {
	sun_family:libc::AF_UNIX as u16,
	sun_path
    }
}

fn seqp_sock()->Result<OwnedFd> {
    let fd = unsafe { libc::socket(
	libc::AF_UNIX,
	libc::SOCK_SEQPACKET,
	0)
    }.unix_ok()?;
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    Ok(fd)
}

trait HasFd {
    fn fd(&self)->&OwnedFd;
}

trait HasBuf {
    fn buf(&self)->&[u8];
    fn buf_mut(&mut self)->&mut Vec<u8>;
}

impl HasFd for Connection {
    fn fd(&self)->&OwnedFd {
	&self.fd
    }
}

impl HasBuf for Connection {
    fn buf(&self)->&[u8] {
	&self.buf[..]
    }

    fn buf_mut(&mut self)->&mut Vec<u8> {
	&mut self.buf
    }
}

trait SendBytes {
    fn send_bytes(&self,data:&[u8])->Result<()>;
}

trait RecvBytes {
    fn receive_bytes(&mut self)->Result<Option<&[u8]>>;
}

impl<S> SendBytes for S
where S:HasFd {
    fn send_bytes(&self,data:&[u8])->Result<()> {
	let ptr = unsafe { transmute::<*const u8,*const c_void>(data.as_ptr()) };
	unsafe { libc::write(self.fd().as_raw_fd(),
			     ptr,
			     data.len()) }.unix_ok()?;
	Ok(())
    }
}

impl Connection {
    pub fn new(fd:OwnedFd)->Self {
	Self {
	    fd,
	    buf:vec![0;4096]
	}
    }
    
    pub fn connect<P:AsRef<Path>>(path:P)->Result<Self> {
	let fd = seqp_sock()?;
	let sun = make_sun(path);
	unsafe { libc::connect(fd.as_raw_fd(),
			       transmute::<*const libc::sockaddr_un,
					   *const libc::sockaddr>(&sun),
			       std::mem::size_of::<libc::sockaddr_un>() as u32) }
	.unix_ok()?;
	Ok(Self::new(fd))
    }
}

impl<S> SendSerialized for S
where S:SendBytes + HasBuf
{
    fn send<T:Serialize>(&mut self,data:&T)->Result<()>
    {
	{
	    let buf = self.buf_mut();
	    buf.clear();
	    data.serialize(&mut rmp_serde::Serializer::new(&mut *buf))?;
	}
	self.send_bytes(self.buf())
    }
}

impl<R> RecvSerialized for R
where R:RecvBytes
{
    fn recv<T:for<'de> Deserialize<'de>>(&mut self)->Result<Option<T>>
    {
	if let Some(d) = self.receive_bytes()? {
	    Ok(rmp_serde::decode::from_read(d)?)
	} else {
	    Ok(None)
	}
    }
}

impl Listener {
    pub fn new<P:AsRef<Path>>(path:P)->Result<Self> {
	let _ = std::fs::remove_file(&path);
	let fd = seqp_sock()?;
	let backlog = 16;
	let sun = make_sun(path);
	unsafe { libc::bind(fd.as_raw_fd(),
			    transmute::<*const libc::sockaddr_un,
					*const libc::sockaddr>(&sun),
			    std::mem::size_of::<libc::sockaddr_un>() as u32) }
	.unix_ok()?;
	unsafe { libc::listen(fd.as_raw_fd(),backlog) };
	nfc::fcntl(fd.as_raw_fd(),nfc::FcntlArg::F_SETFL(nfc::OFlag::O_NONBLOCK))?;

	let mut ep = nse::Epoll::new(EpollCreateFlags::empty())?;

	let ev = EpollEvent::new(EpollFlags::EPOLLIN,0x12345);
	ep.add(&fd,ev)?;

	Ok(Self { ep,fd })
    }

    pub fn fd(&self)->&OwnedFd {
	&self.ep.0
    }

    pub fn accept(&self)->Result<Connection> {
	let fd = unsafe { libc::accept(self.fd.as_raw_fd(),
				       ptr::null_mut(),
				       ptr::null_mut()) }.unix_ok()?;
	let fd = unsafe { OwnedFd::from_raw_fd(fd) };
	Ok(Connection::new(fd))
    }

    pub fn respond_to<T:Serialize>(&mut self,dst:u32,msg:T)->Result<()> {
	todo!()
    }
    
    pub fn broadcast<T:Serialize>(&mut self,msg:T)->Result<()> {
	todo!()
    }
}

impl<S> RecvBytes for S
where S:HasFd + HasBuf
{
    fn receive_bytes(&mut self)->Result<Option<&[u8]>> {
	let fd = self.fd().as_raw_fd();
	let buf = self.buf_mut();
	buf.resize(buf.capacity(),0);
	let ptr = unsafe { transmute::<*mut u8,*mut c_void>(buf.as_mut_ptr()) };
	let m = unsafe { libc::read(fd,
				    ptr,
				    buf.len()) }.unix_ok()?;
	if m == 0 {
	    Ok(None)
	} else {
	    Ok(Some(&buf[0..m as usize]))
	}
    }
}
