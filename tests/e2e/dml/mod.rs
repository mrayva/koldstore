//! DML and mirror-capture E2E category.

mod aaa_changes_since_latency_diagnostics;
mod async_change_log_mirror;
mod async_mirror_worker;
mod change_feed;
mod changes_since_compaction;
mod change_log_mirror;
mod changes_since_latency;
mod cold_dml_matrix;
mod persistent_wal_applier;
mod fk_guard;
mod hydrate_concurrency;
mod copy_to_cold;
mod inbound_fk_guard;
mod alter_table;
mod export_table;
mod move_when;
mod purge_where;
mod cold_schema_evolution;
mod rename_cold;
mod row_lock_hydrate;
mod table_metadata;
mod unique_guard;
mod upsert_hydrate;
mod pgoutput_old_row_cow;
mod wal_applier_footprint;
mod wal_only_seq_cursor;
