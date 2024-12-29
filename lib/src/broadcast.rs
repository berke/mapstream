use super::*;
use log::error;

pub struct BroadcastOptions {
    /// Number of buffers
    num_buffer:usize,
}

impl Default for BroadcastOptions {
    fn default()->Self {
	Self {
	    num_buffer:8
	}
    }
}

#[derive(Clone,Debug,Deserialize,Serialize)]
pub struct Frame<M,D> {
    pub serial:u64,
    pub meta:M,
    pub data:D,
    pub use_before:f64
}

#[derive(Clone,Debug,Deserialize,Serialize)]
pub enum ChannelEventRaw<M,R,D> {
    NewFrame(Frame<M,D>),
    Response(Envelope<R,()>)
}

pub type ChannelEvent<M,R> = ChannelEventRaw<M,R,(PathBuf,usize)>;

#[derive(Clone,Debug,Deserialize,Serialize)]
pub enum ConnectionKind {
    Master,
    Slave
}

impl<C> Protocol for C
where C:Channel {
    type Command = Envelope<C::Command,ConnectionKind>;
    type Response = ChannelEvent<C::Meta,C::Response>;
}

pub struct Broadcast<C:Channel> {
    server:Server<C>,
    channel:PhantomData<C>,
    buffers:Vec<Option<MapBuf>>,
    base:String,
    buffer_serial:u64,
    index:usize,
    serial:u64,
    buf:Vec<u8>,
    frame_period:f64
}

pub struct BufferHandle {
    index:usize,
    buf:MapBuf
}

impl BufferHandle {
    pub fn data_mut<T:Sized>(&mut self)->&mut [T] {
	self.buf.slice_mut()
    }
}

const BUFFER_SIZE : usize = 4096;

impl<C> Broadcast<C>
where C:Channel
{
    pub fn new<P:AsRef<Path>>(path:P,options:BroadcastOptions)->Result<Self> {
	let server = Server::new(&path)?;
	let key = utils::random_u64()?;
	let base = format!("/dev/shm/mapstream-{:016X}",key);
	let buffer_serial = 0;
	let mut buffers = Vec::with_capacity(options.num_buffer);
	for _ in 0..options.num_buffer {
	    buffers.push(None);
	}
	Ok(Self {
	    server,
	    base,
	    buffer_serial,
	    buffers,
	    index:0,
	    channel:PhantomData,
	    serial:0,
	    buf:vec![0;BUFFER_SIZE],
	    frame_period:1.0
	})
    }

    pub fn set_frame_period(&mut self,frame_period:f64) {
	self.frame_period = frame_period;
    }

    pub fn poll_fd(&self)->&OwnedFd {
	self.server.poll_fd()
    }

    pub fn service(&mut self,out:&mut Vec<Envelope<C::Command,ConnectionId>>)
		   ->Result<()>
    {
	let mut events = Vec::new();
	self.server.handle(&mut events)?;
	for se in events.drain(..) {
	    match se {
		ServerEvent::NewConnection(_) => (),
		ServerEvent::Shutdown(_) => (),
		ServerEvent::Error { from,error } => {
		    error!("Error: {} from {:?}",error,from);
		},
		ServerEvent::Incoming { from,payload } => {
		    out.push(Envelope {
			stamp:payload.stamp,
			sender:from,
			payload:payload.payload
		    });
		}
	    }
	}
	Ok(())
    }

    pub fn respond(&mut self,
		   cmd:Envelope<C::Command,ConnectionId>,
		   resp:C::Response)->Result<()>
    {
	self.buf.clear();
	let data = 
	    ChannelEvent::Response(
		Envelope {
		    stamp:cmd.stamp,
		    sender:(),
		    payload:resp
		}
	    );
	self.server.respond_to(cmd.sender,&data)?;
	Ok(())
    }

    pub fn buffer(&mut self,m:usize)->Result<BufferHandle> {
	let index = self.index;
	if let Some(buf) = self.buffers[index].take() {
	    if buf.size() == m {
		return Ok(BufferHandle { index,buf })
	    }
	}
	let buf = MapBuf::create(format!("{}-{:08}-{:08}.raw",
					 self.base,
					 self.buffer_serial,
					 index),m)?;
	self.buffer_serial += 1;
	self.index = (self.index + 1) % self.buffers.len();
	Ok(BufferHandle { index,buf })
    }

    pub fn publish_buffer(&mut self,buffer:BufferHandle,meta:C::Meta) {
	let serial = self.serial;
	self.serial += 1;
	let BufferHandle { index,buf } = buffer;

	let size = buf.size();
	let path = buf.path().clone();

	self.buffers[index] = Some(buf);

	let use_before = utils::timestamp() + self.frame_period;

	let cev : ChannelEvent<C::Meta,C::Response> = ChannelEvent::NewFrame(Frame {
	    serial,
	    meta,
	    use_before,
	    data:(path,size)
	});
	let _ = self.server.broadcast(&cev);
    }
}
