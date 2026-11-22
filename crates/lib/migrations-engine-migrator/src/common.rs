//! What the traits of the migrator interface share.

/// Common base: a migrator is associated with the connection type it
/// works through.
pub trait HasConnection {
    /// The connection type the migrator works through: the one the
    /// migrations run through.
    type Connection;
}

/// Common base: what a session holds while it has the run lock of a
/// ledger. Taking the lock gives it, and releasing the lock takes it back.
pub trait HasRunLock: HasConnection {
    /// The run lock, as the session that took it holds it.
    type RunLock;
}

/// The table a database's migrations ledger is kept in.
///
/// It is meant for types that have no values: one stands in the
/// `CompileTimeConfig` parameter of a function and is never passed.
pub trait LedgerTable: 'static {
    /// The identifier of the table: a plain one, which a migrator may put
    /// into its statements quote-wrapped, with no escaping. Unquoted, a
    /// plain identifier that is a reserved word, such as `user`, would not
    /// parse.
    const NAME: &'static crate::PlainIdentifier;
}
