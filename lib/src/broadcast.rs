use super::*;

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
pub enum ChannelEvent<M,R> {
    NewFrame {
	serial:u64,
	meta:M,
	path:PathBuf,
	size:usize
    },
    Response(Envelope<R,()>)
}

impl<C> Protocol for C
where C:Channel {
    type Command = Envelope<C::Command,()>;
    type Response = ChannelEvent<C::Meta,C::Response>;
}

pub struct Broadcast<C:Channel> {
    server:Server<C>,
    channel:PhantomData<C>,
    buffers:Vec<Option<MapBuf>>,
    base:String,
    index:usize,
    serial:u64,
    buf:Vec<u8>
}

pub enum BroadcastOutcome<C> {
    Command(Envelope<C,ConnectionId>),
    Continue,
    Quit,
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
	let mut server = Server::new(&path)?;
	let key = utils::random_u64()?;
	let base = format!("/dev/shm/mapstream-{:016X}",key);
	let mut buffers = Vec::with_capacity(options.num_buffer);
	for ibuff in 0..options.num_buffer {
	    buffers.push(None);
	}
	Ok(Self {
	    server,
	    base,
	    buffers,
	    index:0,
	    channel:PhantomData,
	    serial:0,
	    buf:vec![0;BUFFER_SIZE]
	})
    }

    pub fn poll_fd(&self)->&OwnedFd {
	self.server.poll_fd()
    }

    pub fn service(&mut self)->Result<BroadcastOutcome<C::Command>> {
	Ok(BroadcastOutcome::Continue)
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

    /// 
    pub fn buffer(&mut self,m:usize)->Result<BufferHandle> {
	let index = self.index;
	if let Some(buf) = self.buffers[index].take() {
	    if buf.size() == m {
		return Ok(BufferHandle { index,buf })
	    }
	}
	let buf = MapBuf::create(format!("{}-{:08}.raw",self.base,index),m)?;
	self.index = (self.index + 1) % self.buffers.len();
	Ok(BufferHandle { index,buf })
    }

    pub fn publish_buffer(&mut self,buffer:BufferHandle,meta:C::Meta) {
	let serial = self.serial;
	self.serial += 1;
	let BufferHandle { index,buf } = buffer;

	let size = buf.size();
	let path = buf.path().clone();

	self.buffers[buffer.index] = Some(buf);

	let cev : ChannelEvent<C::Meta,C::Response> = ChannelEvent::NewFrame {
	    serial,
	    meta,
	    path,
	    size
	};
	self.server.broadcast(&cev); // XXXXXXX
    }
}
