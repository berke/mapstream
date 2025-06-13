use super::*;

use std::marker::PhantomData;

use nix::{
    fcntl as nfc,
    sys::socket as nss
};

const BUFFER_SIZE : usize = 4096;

pub struct Client<P> {
    fd:OwnedFd,
    buf:Vec<u8>,
    blocking:bool,
    fd_blocking:bool,
    phantom:PhantomData<P>
}

pub enum ReceptionOutcome<T> {
    Nothing,
    Closed,
    Something(T)
}

impl<P> Client<P>
where P:Protocol
{
    pub fn from_fd(fd:OwnedFd)->Result<Self> {
	let mut this = Self {
	    fd,
	    buf:Vec::new(),
	    blocking:false,
	    fd_blocking:false,
	    phantom:PhantomData
	};
	this.setfl_blocking(false)?;
	Ok(this)
    }

    pub fn set_blocking(&mut self,blocking:bool) {
	self.blocking = blocking;
    }

    pub fn new<Q:AsRef<Path>>(path:Q)->Result<Self> {
	let fd = nss::socket(
	    nss::AddressFamily::Unix,
	    nss::SockType::SeqPacket,
	    nss::SockFlag::empty(),
	    None)?;
	let sun = nss::UnixAddr::new(path.as_ref())?;
	nss::connect(fd.as_raw_fd(),&sun)?;
	Self::from_fd(fd)
    }

    pub fn poll_fd(&self)->&OwnedFd {
	&self.fd
    }

    fn setfl_blocking(&mut self,blocking:bool)->Result<()> {
	let mut fl = nfc::OFlag::from_bits(
	    nfc::fcntl(self.fd.as_raw_fd(),nfc::FcntlArg::F_GETFL)?)
	    .unwrap_or(nfc::OFlag::empty());
	if blocking {
	    fl &= !nfc::OFlag::O_NONBLOCK;
	} else {
	    fl |= nfc::OFlag::O_NONBLOCK;
	}
	nfc::fcntl(self.fd.as_raw_fd(),nfc::FcntlArg::F_SETFL(fl))?;
	self.fd_blocking = blocking;
	Ok(())
    }

    pub fn send(&mut self,msg:&P::Command)->Result<()> {
	self.buf.clear();
	msg.serialize(&mut serde_json::Serializer::new(&mut self.buf))?;

	if !self.fd_blocking {
	    self.setfl_blocking(true)?;
	}
	nss::send(self.fd.as_raw_fd(),&self.buf[..],nss::MsgFlags::empty())?;
	Ok(())
    }

    pub fn receive(&mut self)->Result<ReceptionOutcome<P::Response>> {
	if self.blocking != self.fd_blocking {
	    self.setfl_blocking(self.blocking)?;
	}

	self.buf.resize(BUFFER_SIZE,0);
	let m = nix::unistd::read(self.fd.as_raw_fd(),&mut self.buf[..]);
	match utils::again(m)? {
	    None => Ok(ReceptionOutcome::Nothing),
	    Some(0) => Ok(ReceptionOutcome::Closed),
	    Some(m) => {
		let payload = serde_json::from_reader(&self.buf[0..m])?;
		Ok(ReceptionOutcome::Something(payload))
	    }
	}
    }
}
