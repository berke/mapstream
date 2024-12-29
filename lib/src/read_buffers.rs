use super::*;

use std::{
    rc::Rc,
    cell::RefCell,
    collections::{
	HashMap,
	BTreeMap
    }
};

pub struct BufEntry {
    pos:usize,
    buf:MapBuf
}

impl BufEntry {
    pub fn buf(&self)->&MapBuf {
	&self.buf
    }
}

pub struct ReadBuffers {
    capacity:usize,
    index:HashMap<PathBuf,Rc<RefCell<BufEntry>>>,
    order:Vec<Rc<RefCell<BufEntry>>>
}

impl ReadBuffers {
    pub fn new(capacity:usize)->Self {
	Self {
	    capacity,
	    index:HashMap::new(),
	    order:Vec::new(),
	}
    }

    fn evict(&mut self) {
	let n = self.order.len();
	if n >= self.capacity {
	    if let Some(ent) = self.order.pop() {
		self.index.remove(ent.borrow().buf.path());
	    }
	}
    }

    fn get_inner(&mut self,path:&PathBuf)->Result<Rc<RefCell<BufEntry>>> {
	if let Some(ent) = self.index.get(path) {
	    return Ok(Rc::clone(ent))
	}

	self.evict();
	let pos = self.order.len();
	let buf = MapBuf::open(path)?;
	let ent = Rc::new(RefCell::new(BufEntry { pos,buf }));
	self.index.insert(path.clone(),Rc::clone(&ent));
	self.order.push(Rc::clone(&ent));
	Ok(ent)
    }

    fn promote(&mut self,ent:&Rc<RefCell<BufEntry>>) {
	let pos1 = ent.borrow().pos;
	self.order.swap(0,pos1);
	ent.borrow_mut().pos = 0;
	self.order[pos1].borrow_mut().pos = pos1;
    }

    pub fn get(&mut self,path:&PathBuf)->Result<Rc<RefCell<BufEntry>>> {
	let ent = self.get_inner(path)?;
	self.promote(&ent);
	Ok(ent)
    }
}
