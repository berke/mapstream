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
	Ok(Self {
	    fd,
	    buf:Vec::new(),
	    phantom:PhantomData
	})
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

    pub fn send(&mut self,msg:&P::Command)->Result<()> {
	self.buf.clear();
	msg.serialize(&mut rmp_serde::Serializer::new(&mut self.buf))?;

	let mut fl = nfc::OFlag::from_bits(
	    nfc::fcntl(self.fd.as_raw_fd(),nfc::FcntlArg::F_GETFL)?)
	    .unwrap_or(nfc::OFlag::empty());
	fl &= !nfc::OFlag::O_NONBLOCK;
	nfc::fcntl(self.fd.as_raw_fd(),nfc::FcntlArg::F_SETFL(fl))?;

	nss::send(self.fd.as_raw_fd(),&self.buf[..],nss::MsgFlags::empty())?;
	Ok(())
    }

    pub fn receive(&mut self)->Result<ReceptionOutcome<P::Response>> {
	let mut fl = nfc::OFlag::from_bits(
	    nfc::fcntl(self.fd.as_raw_fd(),nfc::FcntlArg::F_GETFL)?)
	    .unwrap_or(nfc::OFlag::empty());
	fl |= nfc::OFlag::O_NONBLOCK;
	nfc::fcntl(self.fd.as_raw_fd(),nfc::FcntlArg::F_SETFL(fl))?;

	self.buf.resize(BUFFER_SIZE,0);
	let m = nix::unistd::read(self.fd.as_raw_fd(),&mut self.buf[..]);
	match utils::again(m)? {
	    None => Ok(ReceptionOutcome::Nothing),
	    Some(0) => Ok(ReceptionOutcome::Closed),
	    Some(m) => {
		let payload = rmp_serde::decode::from_read(&self.buf[0..m])?;
		Ok(ReceptionOutcome::Something(payload))
	    }
	}
    }
}
