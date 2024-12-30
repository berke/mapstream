use anyhow::{
    anyhow,
    Result
};
use std::{
    mem::transmute,
    num::NonZero,
    path::{
	Path,
	PathBuf
    },
    os::fd::{
	OwnedFd,
	FromRawFd
    },
    ptr::NonNull,
};
use libc::c_void;
use nix::{
    sys::mman as mm,
    fcntl::{
	self as fc,
	OFlag
    },
    sys::stat::Mode
};

pub struct MapBuf {
    path:PathBuf,
    #[allow(dead_code)]
    fd:OwnedFd,
    size:usize,
    delete:bool,
    ptr:*mut c_void // T
}

impl MapBuf {
    pub fn size(&self)->usize {
	self.size
    }

    pub fn path(&self)->&PathBuf {
	&self.path
    }
    
    pub fn create<P:AsRef<Path>>(path:P,size:usize)->Result<Self> {
	let fd = fc::open(path.as_ref(),
			  OFlag::O_CREAT | OFlag::O_RDWR,
			  Mode::S_IRUSR | Mode::S_IWUSR)?;
	let fd = unsafe { OwnedFd::from_raw_fd(fd) };
	nix::unistd::ftruncate(&fd,size as i64)?;
	let ptr = unsafe {
	    mm::mmap(
		None,
		NonZero::new(size).ok_or_else(|| anyhow!("Size must not be zero"))?,
		mm::ProtFlags::PROT_READ | mm::ProtFlags::PROT_WRITE,
		mm::MapFlags::MAP_SHARED,
		&fd,
		0)?
	};
	let ptr = ptr.as_ptr();
	// let ptr = unsafe { transmute::<*mut c_void,*mut T>(ptr) };
	let path : PathBuf = path.as_ref().into();
	Ok(Self { fd,size,ptr,path,delete:true })
    }

    pub fn open<P:AsRef<Path>>(path:P)->Result<Self> {
	let fd = fc::open(path.as_ref(),
			  OFlag::O_RDONLY,
			  Mode::S_IRUSR)?;
	let fs = nix::sys::stat::fstat(fd)?;
	let size : usize = fs.st_size.try_into()?;
	let fd = unsafe { OwnedFd::from_raw_fd(fd) };
	let ptr = unsafe {
	    mm::mmap(
		None,
		NonZero::new(size).ok_or_else(|| anyhow!("Size must not be zero"))?,
		mm::ProtFlags::PROT_READ,
		mm::MapFlags::MAP_SHARED,
		&fd,
		0)?
	};
	let ptr = ptr.as_ptr();
	let path : PathBuf = path.as_ref().into();
	Ok(Self { fd,size,ptr,path,delete:false })
    }

    pub fn slice<T:Sized>(&self)->&[T] {
	let nelem = self.size / std::mem::size_of::<T>();
	let ptr = unsafe { transmute::<*mut c_void,*mut T>(self.ptr) };
	unsafe { std::slice::from_raw_parts(ptr,nelem) }
    }

    pub fn slice_mut<T:Sized>(&mut self)->&mut [T] {
	let nelem = self.size / std::mem::size_of::<T>();
	let ptr = unsafe { transmute::<*mut c_void,*mut T>(self.ptr) };
	unsafe { std::slice::from_raw_parts_mut(ptr,nelem) }
    }
}

impl Drop for MapBuf {
    fn drop(&mut self) {
	unsafe {
	    if let Some(nn) = NonNull::new(self.ptr) {
		let _ = mm::munmap(nn,self.size);
	    }
	};
	if self.delete {
	    let _ = std::fs::remove_file(&self.path);
	}
    }
}
