use super::*;

pub struct Buffers {
    buffers:Vec<Option<MapBuf>>,
    base:String,
    buffer_serial:u64,
    index:usize,
}

pub struct BufferHandle {
    index:usize,
    buf:MapBuf
}

impl BufferHandle {
    pub fn buf(&self)->&MapBuf {
	&self.buf
    }
    
    pub fn data_mut<T:Sized>(&mut self)->&mut [T] {
	self.buf.slice_mut()
    }
}

impl Buffers {
    pub fn new(num_buffer:usize)->Result<Self> {
	let key = utils::random_u64()?;
	let base = format!("/dev/shm/mapstream-{:016X}",key);
	let buffer_serial = 0;
	let mut buffers = Vec::with_capacity(num_buffer);
	for _ in 0..num_buffer {
	    buffers.push(None);
	}
	Ok(Self {
	    base,
	    buffer_serial,
	    buffers,
	    index:0,
	})
    }

    pub fn get(&mut self,m:usize)->Result<BufferHandle> {
	let index = self.index;
	self.index = (index + 1) % self.buffers.len();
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
	Ok(BufferHandle { index,buf })
    }

    pub fn put(&mut self,buffer:BufferHandle) {
	let BufferHandle { index,buf } = buffer;
	self.buffers[index] = Some(buf);
    }
}
