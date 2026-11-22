//! What the traits of the migrator interface share.

/// Common base: a migrator is associated with the connection type it
/// works through.
pub trait HasConnection {
    /// The connection type the migrator works through: the one the
    /// migrations run through.
    type Connection;
}

/// The table a database's migrations ledger is kept in.
///
/// It is meant for types that have no values: one stands in the
/// `CompileTimeConfig` parameter of a function and is never passed.
pub trait LedgerTable: 'static {
    /// The identifier of the table.
    ///
    /// It is an internal constant, not operator input: a migrator may put
    /// it into its statements as it is.
    const NAME: &'static str;
}
