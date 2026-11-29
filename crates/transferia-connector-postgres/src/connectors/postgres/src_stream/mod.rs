mod config;
mod event;
mod identity;
mod lease;
mod pgoutput;
mod plugin;
mod publication;
mod reader;
mod relation_identity;
mod slot_recovery;
mod statistics;
mod wal2json;

pub(crate) use config::replication_slot;
pub use config::{LogicalDecoder, PostgresReplicationConfig, ReplicationPlugin};
pub(crate) use identity::{
    authoritative_table_identities, AuthoritativeTableIdentity, PostgresSourceIdentity,
    PostgresSystemIdentity,
};
pub(crate) use lease::ReplicationLease;
pub(crate) use plugin::resolve_plugin;
pub(crate) use publication::{is_replication_contract_violation, validate_pgoutput_publication};
pub(crate) use reader::PostgresReplicationSource;
pub(crate) use slot_recovery::{is_replication_safety_violation, replication_safety_violation};

#[cfg(test)]
mod tests;
