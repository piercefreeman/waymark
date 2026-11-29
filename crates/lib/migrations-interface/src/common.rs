//! What the traits of the migrations interface share.

/// Common base: the migrations of a database work through a connection
/// the caller gives them.
pub trait HasConnection {
    /// The connection type the migrations work through.
    type Connection;
}
