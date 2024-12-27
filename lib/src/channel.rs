use super::*;

pub trait Channel {
    /// Metadata
    type Meta : Serialize + for<'de> Deserialize<'de>;

    type Command : Serialize + for<'de> Deserialize<'de>;
    type Response : Serialize + for<'de> Deserialize<'de>;
}
