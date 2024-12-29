use super::*;

use std::{
    collections::HashMap,
    os::fd::FromRawFd,
    time::Duration
};
use nix::sys::socket as nss;
use nix::sys::epoll as nse;
use nix::poll::PollTimeout;
use log::warn;

use nse::{
    Epoll,
    EpollCreateFlags,
    EpollEvent,
    EpollFlags,
    EpollOp,
};

#[derive(Clone,Copy,Debug,Hash,Eq,PartialEq)]
pub struct ConnectionId(u64);

pub struct Connection {
    id:ConnectionId,
    fd:OwnedFd,
    buf:Vec<u8>
}

#[derive(Debug)]
pub enum ServerEvent {
    NewConnection(ConnectionId),
    Incoming {
	from:ConnectionId,
	payload:Vec<u8>
    },
    Shutdown(ConnectionId)
}

enum Token {
    Accept,
    Connection(ConnectionId)
}

pub struct Server {
    ep:Epoll,
    fd:OwnedFd,
    id:u64,
    connections:HashMap<ConnectionId,Connection>
}

const TIMEOUT_MS : u64 = 100;
const BUFFER_SIZE : usize = 4096;

impl TryFrom<u64> for Token {
    type Error = Error;

    fn try_from(x:u64)->Result<Self> {
	if x == 0 {
	    Ok(Self::Accept)
	} else {
	    Ok(Self::Connection(ConnectionId(x - 1)))
	}
    }
}

impl From<Token> for u64 {
    fn from(token:Token)->u64 {
	match token {
	    Token::Accept => 0,
	    Token::Connection(ConnectionId(id)) => id + 1
	}
    }
}

use nix::errno::Errno;

fn again(res:Result<usize,Errno>)->Result<Option<usize>,Errno> {
    match res {
	Ok(n) => Ok(Some(n)),
	Err(nix::Error::EAGAIN) |
	Err(nix::Error::EINTR) => Ok(None),
	Err(e) => Err(e)
    }
}

impl Connection {
    pub fn new(id:ConnectionId,fd:OwnedFd)->Self {
	Self {
	    id,
	    fd,
	    buf:vec![0;BUFFER_SIZE]
	}
    }

    pub fn handle(&mut self,events:EpollFlags,out:&mut Vec<ServerEvent>)
		  ->Result<()>
    {
	if events.contains(EpollFlags::EPOLLIN) {
	    loop {
		let m = nix::unistd::read(self.fd.as_raw_fd(),&mut self.buf[..]);
		match again(m)? {
		    None => break,
		    Some(0) => break,
		    Some(m) => {
			let payload : Vec<u8> = self.buf[0..m].into();
			out.push(ServerEvent::Incoming { from:self.id,
							 payload });
		    }
		}
	    }
	}

	if events.contains(EpollFlags::EPOLLHUP) {
	    out.push(ServerEvent::Shutdown(self.id));
	}
	
	Ok(())
    }

    pub fn send(&mut self,msg:&[u8])->Result<()> {
	nss::send(self.fd.as_raw_fd(),msg,nss::MsgFlags::empty())?;
	Ok(())
    }
}

impl Server {
    pub fn new<P:AsRef<Path>>(path:P)->Result<Self> {
	let _ = std::fs::remove_file(&path);
	let fd = nss::socket(
	    nss::AddressFamily::Unix,
	    nss::SockType::SeqPacket,
	    nss::SockFlag::SOCK_NONBLOCK,
	    None)?;
	let sun = nss::UnixAddr::new(path.as_ref())?;
	nss::bind(fd.as_raw_fd(),&sun)?;
	let backlog = nss::Backlog::new(16)?;
	nss::listen(&fd,backlog)?;

	let mut ep = nse::Epoll::new(EpollCreateFlags::empty())?;
	let ev = EpollEvent::new(EpollFlags::EPOLLIN,0);
	ep.add(&fd,ev)?;

	Ok(Self { ep,fd,id:0,connections:HashMap::new() })
    }

    pub fn poll_fd(&self)->&OwnedFd {
	&self.ep.0
    }

    pub fn accept(&mut self,out:&mut Vec<ServerEvent>)->Result<()> {
	let id = ConnectionId(self.id);
	self.id += 1;
	let fd = nss::accept4(self.fd.as_raw_fd(),
			      nss::SockFlag::SOCK_NONBLOCK)?;
	let fd = unsafe { OwnedFd::from_raw_fd(fd) };

	let ev = EpollEvent::new(EpollFlags::EPOLLIN
				 | EpollFlags::EPOLLERR
				 | EpollFlags::EPOLLHUP,
				 Token::Connection(id).into());
	self.ep.add(&fd,ev)?;

	let conn = Connection::new(id,fd);
	self.connections.insert(id,conn);

	out.push(ServerEvent::NewConnection(id));

	Ok(())
    }

    pub fn broadcast(&mut self,msg:&[u8])->Result<()> {
	for (_,conn) in self.connections.iter_mut() {
	    conn.send(msg)?;
	}
	Ok(())
    }

    pub fn handle(&mut self,out:&mut Vec<ServerEvent>)->Result<()> {
	let timeout : PollTimeout = Duration::from_millis(TIMEOUT_MS).try_into()?;
	let mut events = [EpollEvent::empty();32];
	let n =
	    match self.ep.wait(&mut events,timeout) {
		Ok(n) => Ok(n),
		Err(nix::Error::EAGAIN) |
		Err(nix::Error::EINTR) => Ok(0),
		Err(e) => Err(e)
	    }?;

	if n > 0 {
	    for event in events.iter().take(n) {
		let token : Token = event.data().try_into()?;
		match token {
		    Token::Accept => self.accept(out)?,
		    Token::Connection(id) => self.connection(id,event.events(),out)?
		}
	    }
	}

	for se in out {
	    if let ServerEvent::Shutdown(id) = se {
		self.connections.remove(&id);
	    }
	}

	Ok(())
    }

    pub fn connection(&mut self,id:ConnectionId,events:EpollFlags,
		      out:&mut Vec<ServerEvent>)->Result<()> {
	if let Some(conn) = self.connections.get_mut(&id) {
	    conn.handle(events,out)?;
	} else {
	    warn!("Stale connection {} activated",id.0);
	}
	Ok(())
    }
}
