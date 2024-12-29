use super::*;

use std::{
    collections::HashMap,
    os::fd::FromRawFd,
    marker::PhantomData,
    time::Duration
};
use nix::{
    poll::PollTimeout,
    sys::{
	socket as nss,
	epoll as nse,
    }
};
use log::warn;

use nse::{
    Epoll,
    EpollCreateFlags,
    EpollEvent,
    EpollFlags,
};

#[derive(Clone,Copy,Debug,Hash,Eq,PartialEq)]
pub struct ConnectionId(u64);

pub struct Connection {
    id:ConnectionId,
    fd:OwnedFd,
    buf:Vec<u8>,
    control:bool
}

#[derive(Debug)]
pub enum ServerEvent<P:Protocol> {
    NewConnection(ConnectionId),
    Incoming {
	from:ConnectionId,
	payload:P::Command
    },
    Error {
	from:ConnectionId,
	error:String
    },
    Shutdown(ConnectionId)
}

enum Token {
    Accept,
    Connection(ConnectionId)
}

pub struct Server<P:Protocol> {
    ep:Epoll,
    fd:OwnedFd,
    id:u64,
    connections:HashMap<ConnectionId,Connection>,
    phantom:PhantomData<P>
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

impl Connection {
    pub fn new(id:ConnectionId,fd:OwnedFd,control:bool)->Self {
	Self {
	    id,
	    fd,
	    buf:vec![0;BUFFER_SIZE],
	    control
	}
    }

    fn handle_message<P:Protocol>(&self,
				  buf:&[u8],
				  out:&mut Vec<ServerEvent<P>>)
				  ->Result<()>
    {
	let payload = rmp_serde::decode::from_read(buf)?;
	out.push(ServerEvent::Incoming { from:self.id,
					 payload });
	Ok(())
    }
    
    pub fn handle<P:Protocol>(&mut self,events:EpollFlags,
			      out:&mut Vec<ServerEvent<P>>)
			      ->Result<()>
    {
	if events.contains(EpollFlags::EPOLLIN) {
	    loop {
		let m = nix::unistd::read(self.fd.as_raw_fd(),&mut self.buf[..]);
		match utils::again(m)? {
		    None => break,
		    Some(0) => break,
		    Some(m) => {
			match self.handle_message(&self.buf[0..m],out) {
			    Ok(()) => (),
			    Err(e) => out.push(
				ServerEvent::Error {
				    from:self.id,
				    error:e.to_string()
				})
			}
		    }
		}
	    }
	}

	if events.contains(EpollFlags::EPOLLHUP) {
	    out.push(ServerEvent::Shutdown(self.id));
	}
	
	Ok(())
    }

    pub fn send<P:Protocol>(&mut self,msg:&P::Response)->Result<()> {
	self.buf.clear();
	msg.serialize(&mut rmp_serde::Serializer::new(&mut self.buf))?;
	nss::send(self.fd.as_raw_fd(),&self.buf[..],nss::MsgFlags::empty())?;
	Ok(())
    }
}

impl<P> Server<P>
where P:Protocol
{
    pub fn new<Q:AsRef<Path>>(path:Q)->Result<Self> {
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

	let ep = nse::Epoll::new(EpollCreateFlags::empty())?;
	let ev = EpollEvent::new(EpollFlags::EPOLLIN,0);
	ep.add(&fd,ev)?;

	Ok(Self { ep,fd,id:0,connections:HashMap::new(),phantom:PhantomData })
    }

    pub fn poll_fd(&self)->&OwnedFd {
	&self.ep.0
    }

    pub fn add_control(&mut self)->Result<OwnedFd> {
	let (s1,s2) = nss::socketpair(
	    nss::AddressFamily::Unix,
	    nss::SockType::SeqPacket,
	    None,
	    nss::SockFlag::SOCK_NONBLOCK)?;
	self.add_connection(s1,true)?;
	Ok(s2)
    }

    fn add_connection(&mut self,fd:OwnedFd,control:bool)->Result<ConnectionId> {
	let id = ConnectionId(self.id);
	self.id += 1;
	let ev = EpollEvent::new(EpollFlags::EPOLLIN
				 | EpollFlags::EPOLLERR
				 | EpollFlags::EPOLLHUP,
				 Token::Connection(id).into());
	self.ep.add(&fd,ev)?;
	let conn = Connection::new(id,fd,control);
	self.connections.insert(id,conn);
	Ok(id)
    }

    pub fn accept(&mut self,out:&mut Vec<ServerEvent<P>>)->Result<()> {
	let fd = nss::accept4(self.fd.as_raw_fd(),
			      nss::SockFlag::SOCK_NONBLOCK)?;
	let fd = unsafe { OwnedFd::from_raw_fd(fd) };
	let id = self.add_connection(fd,false)?;
	out.push(ServerEvent::NewConnection(id));
	Ok(())
    }

    pub fn respond_to(&mut self,id:ConnectionId,msg:&P::Response)->Result<()> {
	if let Some(conn) = self.connections.get_mut(&id) {
	    conn.send::<P>(msg)?;
	} else {
	    bail!("Attempt to send on stale connection");
	}
	Ok(())
    }

    pub fn broadcast(&mut self,msg:&P::Response)->Result<()> {
	for (_,conn) in self.connections.iter_mut() {
	    if !conn.control {
		let _ = conn.send::<P>(msg); // XXX
	    }
	}
	Ok(())
    }

    pub fn handle(&mut self,out:&mut Vec<ServerEvent<P>>)->Result<()> {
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
		self.connections.remove(id);
	    }
	}

	Ok(())
    }

    pub fn connection(&mut self,id:ConnectionId,events:EpollFlags,
		      out:&mut Vec<ServerEvent<P>>)->Result<()> {
	if let Some(conn) = self.connections.get_mut(&id) {
	    conn.handle(events,out)?;
	} else {
	    warn!("Stale connection {} activated",id.0);
	}
	Ok(())
    }
}
