use super::*;

use std::{
    collections::HashMap,
    os::fd::FromRawFd,
    marker::PhantomData,
    time::Duration,
    thread::JoinHandle
};
use nix::{
    poll::PollTimeout,
    sys::{
	socket as nss,
	epoll as nse,
    }
};
use log::{
    error,
    info,
    warn
};

use nse::{
    Epoll,
    EpollCreateFlags,
    EpollEvent,
    EpollFlags,
};

#[derive(Clone,Copy,Debug,Deserialize,Hash,Eq,PartialEq,Serialize)]
pub struct ConnectionId(u64);

pub struct Connection {
    fd:OwnedFd,
    buf:Vec<u8>,
    shutdown:bool
}

#[derive(Debug,Deserialize,Serialize)]
pub enum ControlResponse<P:Protocol> {
    Quit,
    Broadcast(P::Response),
    SendTo {
	to:ConnectionId,
	payload:P::Response
    }
}

#[derive(Debug,Deserialize,Serialize)]
pub enum ControlCommand<P:Protocol> {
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

pub struct Control<P> {
    phantom:PhantomData<P>
}

impl<P> Protocol for Control<P>
where P:Protocol {
    type Command = ControlResponse<P>;
    type Response = ControlCommand<P>;
}

#[derive(Debug)]
enum Token {
    Accept,
    Control,
    Connection(ConnectionId)
}

pub struct Server<P:Protocol> {
    ep:Epoll,
    fd:OwnedFd,
    id:u64,
    connections:HashMap<ConnectionId,Connection>,
    control:Connection,
    phantom:PhantomData<P>
}

const TIMEOUT_MS : u64 = 100;
const BUFFER_SIZE : usize = 4096;

impl TryFrom<u64> for Token {
    type Error = Error;

    fn try_from(x:u64)->Result<Self> {
	if x == 0 {
	    Ok(Self::Accept)
	} else if x == 1 {
	    Ok(Self::Control)
	} else {
	    Ok(Self::Connection(ConnectionId(x - 2)))
	}
    }
}

impl From<Token> for u64 {
    fn from(token:Token)->u64 {
	match token {
	    Token::Accept => 0,
	    Token::Control => 1,
	    Token::Connection(ConnectionId(id)) => id + 2
	}
    }
}

impl Connection {
    pub fn new(fd:OwnedFd)->Self {
	Self {
	    fd,
	    buf:vec![0;BUFFER_SIZE],
	    shutdown:false
	}
    }

    pub fn shutdown(&self)->bool {
	self.shutdown
    }

    pub fn shut_it_down(&mut self) {
	let _ = nss::shutdown(self.fd.as_raw_fd(),nss::Shutdown::Both);
	self.shutdown = true;
    }

    pub fn handle<F>(&mut self,events:EpollFlags,mut f:F)->Result<()>
    where F:FnMut(&[u8])->Result<()>
    {
	if events.contains(EpollFlags::EPOLLIN) {
	    loop {
		self.buf.resize(BUFFER_SIZE,0);
		let m = nix::unistd::read(self.fd.as_raw_fd(),&mut self.buf[..]);
		match utils::again(m)? {
		    None => break,
		    Some(0) => break,
		    Some(m) => f(&self.buf[0..m])?
		}
	    }
	}

	if events.contains(EpollFlags::EPOLLHUP) {
	    error!("Remote end closed connection");
	    self.shutdown = true;
	}

	Ok(())
    }

    pub fn send<P:Serialize>(&mut self,msg:&P)->Result<()> {
	self.buf.clear();
	msg.serialize(&mut serde_json::Serializer::new(&mut self.buf))?;
	nss::send(self.fd.as_raw_fd(),&self.buf[..],nss::MsgFlags::empty())?;
	Ok(())
    }
}

impl<P> Server<P>
where P:Protocol
{
    pub fn new<Q:AsRef<Path>>(path:Q)->Result<(Self,Client<Control<P>>)> {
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

	let (s1,s2) = nss::socketpair(
	    nss::AddressFamily::Unix,
	    nss::SockType::SeqPacket,
	    None,
	    nss::SockFlag::SOCK_NONBLOCK)?;
	let control = Self::add_connection(&ep,s1,Token::Control)?;

	let this =
	    Self { ep,
		   fd,
		   id:0,
		   connections:HashMap::new(),
		   control,
		   phantom:PhantomData };

	let client = Client::from_fd(s2)?;

	Ok((this,client))
    }

    pub fn poll_fd(&self)->&OwnedFd {
	&self.ep.0
    }

    fn add_connection(ep:&Epoll,fd:OwnedFd,token:Token)->Result<Connection> {
	let ev = EpollEvent::new(EpollFlags::EPOLLIN
				 | EpollFlags::EPOLLERR
				 | EpollFlags::EPOLLHUP,
				 token.into());
	ep.add(&fd,ev)?;
	Ok(Connection::new(fd))
    }

    fn accept(&mut self)->Result<()> {
	let fd = nss::accept4(self.fd.as_raw_fd(),
			      nss::SockFlag::SOCK_NONBLOCK)?;
	let fd = unsafe { OwnedFd::from_raw_fd(fd) };
	let id = ConnectionId(self.id);
	self.id += 1;
	let conn = Self::add_connection(&mut self.ep,fd,Token::Connection(id).into())?;
	self.connections.insert(id,conn);
	self.control.send::<ControlCommand<P>>(&ControlCommand::NewConnection(id))?;
	Ok(())
    }

    fn respond_to(&mut self,id:ConnectionId,msg:&P::Response)->Result<()> {
	if let Some(conn) = self.connections.get_mut(&id) {
	    conn.send(msg)?;
	} else {
	    bail!("Attempt to send on stale connection");
	}
	Ok(())
    }

    fn broadcast(&mut self,msg:&P::Response)->Result<()> {
	for (id,conn) in self.connections.iter_mut() {
	    match conn.send(msg) {
		Ok(()) => (),
		Err(e) => {
		    error!("Error broadcasting to {:?}: {}",id,e);
		}
	    }
	}
	Ok(())
    }

    pub fn handle(&mut self)->Result<bool> {
	let timeout : PollTimeout = Duration::from_millis(TIMEOUT_MS).try_into()?;
	let mut events = [EpollEvent::empty();32];
	let n =
	    match self.ep.wait(&mut events,timeout) {
		Ok(n) => Ok(n),
		Err(nix::Error::EAGAIN) |
		Err(nix::Error::EINTR) => Ok(0),
		Err(e) => Err(e)
	    }?;

	let mut quit = false;
	if n > 0 {
	    for event in events.iter().take(n) {
		let token : Token = event.data().try_into()?;
		match token {
		    Token::Accept => self.accept()?,
		    Token::Connection(id) => {
			match self.connection(id,event.events()) {
			    Ok(()) => (),
			    Err(e) => {
				error!("Error handling connection {:?}: {}",id,e);
			    }
			}
		    },
		    Token::Control => {
			match self.handle_control(event.events()) {
			    Ok(q) => quit |= q,
			    Err(e) => {
				error!("Error handling control: {}",e);
			    }
			}
		    }
		}
	    }
	}

	self.connections.retain(|&id,c| {
	    if c.shutdown() {
		c.shut_it_down();
		// let _ = self.control.send::<ControlCommand<P>>(&ControlCommand::Shutdown(id));
		let _ = self.control.send::<ControlCommand<P>>(&ControlCommand::Shutdown(id));
		false
	    } else {
		true
	    }
	});

	Ok(quit)
    }

    fn handle_control(&mut self,events:EpollFlags)->Result<bool> {
	let mut out = Vec::new();
	self.control.handle(events,|msg:&[u8]|->Result<()> {
	    let p : Result<ControlResponse<P>,_> = serde_json::from_reader(msg);
	    match p {
		Ok(p) => out.push(p),
		Err(e) => {
		    error!("Invalid message: {} {:?}",e,msg);
		}
	    }
	    Ok(())
	})?;
	let mut quit = false;
	for p in out.drain(..) {
	    match p {
		ControlResponse::Quit => quit = true,
		ControlResponse::Broadcast(resp) => {
		    self.broadcast(&resp)?;
		},
		ControlResponse::SendTo { to,payload } => {
		    self.respond_to(to,&payload)?;
		}
	    }
	}
	Ok(quit)
    }

    fn connection(&mut self,id:ConnectionId,events:EpollFlags)->Result<()> {
	if let Some(conn) = self.connections.get_mut(&id) {
	    conn.handle(events,|msg:&[u8]|->Result<()> {
		let p : Result<P::Command,_> = serde_json::from_reader(msg);
		match p {
		    Ok(payload) => {
			self.control.send::<ControlCommand<P>>(&ControlCommand::Incoming {
			    from:id,
			    payload
			})?;
		    },
		    Err(e) => {
			error!("Invalid message: {} {:?}",e,String::from_utf8_lossy(msg));
		    }
		}
		Ok(())
	    })?;
	} else {
	    warn!("Stale connection {} activated",id.0);
	}
	Ok(())
    }

    pub fn run_thread(&mut self)->Result<()> {
	while !self.handle()? {
	}
	Ok(())
    }
}

pub fn thread<P:Protocol + Send + 'static>(mut server:Server<P>)->JoinHandle<()> {
    std::thread::spawn(move || {
	match server.run_thread() {
	    Ok(()) => info!("Server finished"),
	    Err(e) => error!("Server error: {}",e),
	}
    })
}
