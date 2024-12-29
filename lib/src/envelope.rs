use super::*;

#[derive(Copy,Clone,Debug,Deserialize,Serialize)]
pub struct Stamp(pub u64);

#[derive(Clone,Debug,Deserialize,Serialize)]
pub struct Envelope<P,I> {
    pub stamp:Stamp,
    pub sender:I,
    pub payload:P
}

impl<P,I> Envelope<P,I> {
    pub fn payload(&self)->&P {
	&self.payload
    }
}
