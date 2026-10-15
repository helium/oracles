use anyhow::Context;
use helium_iceberg::{BoxedDataWriter, IntoBoxedDataWriter};

// `data_transfer` schemas live in `helium-iceberg-oracles`; re-exported here so
// existing `iceberg::*` paths keep resolving.
pub use helium_iceberg_oracles::data_transfer::{
    burn_event, burned_session, invalid_session, multiplier_ticket_history, session,
    IcebergBurnEvent, IcebergBurnedDataTransferSession, IcebergDataTransferSession,
    IcebergInvalidDataTransferSession, IcebergMultiplierTicket, NAMESPACE, REASON_COLUMN,
};

// Valid sessions go to `data_transfer.sessions`; rejected sessions go to the
// sibling `data_transfer.invalid_sessions` (same schema plus a `reason` column).
// Burned sessions have no invalid counterpart.
pub type DataTransferWriter = BoxedDataWriter<IcebergDataTransferSession>;
pub type InvalidDataTransferWriter = BoxedDataWriter<IcebergInvalidDataTransferSession>;
pub type BurnedDataTransferWriter = BoxedDataWriter<IcebergBurnedDataTransferSession>;
/// HIP-150: every multiplier ticket seen, accepted or refused.
pub type MultiplierTicketWriter = BoxedDataWriter<IcebergMultiplierTicket>;
/// The burn event log, copied from Postgres.
pub type BurnEventWriter = BoxedDataWriter<IcebergBurnEvent>;

/// Every Iceberg writer this service uses.
pub struct Writers {
    pub session: DataTransferWriter,
    pub invalid_session: InvalidDataTransferWriter,
    pub burned_session: BurnedDataTransferWriter,
    pub multiplier_ticket: MultiplierTicketWriter,
    pub burn_event: BurnEventWriter,
}

/// Columns added to live tables after they were first created, which this
/// binary writes.
const ADDED_COLUMNS: [(&str, &[&str]); 3] = [
    (session::TABLE_NAME, &["file_ts", "record_index"]),
    (invalid_session::TABLE_NAME, &["file_ts", "record_index"]),
    (burned_session::TABLE_NAME, &["signature"]),
];

pub async fn get_writers(settings: &helium_iceberg::Settings) -> anyhow::Result<Writers> {
    let catalog = settings.connect().await.context("connecting to catalog")?;

    catalog.create_namespace_if_not_exists(NAMESPACE).await?;

    let session_writer = catalog
        .create_table_if_not_exists(session::table_definition()?)
        .await?;
    let invalid_session_writer = catalog
        .create_table_if_not_exists(invalid_session::table_definition()?)
        .await?;

    let burned_session_writer = catalog
        .create_table_if_not_exists(burned_session::table_definition()?)
        .await?;
    let multiplier_ticket_writer = catalog
        .create_table_if_not_exists(multiplier_ticket_history::table_definition()?)
        .await?;
    let burn_event_writer = catalog
        .create_table_if_not_exists(burn_event::table_definition()?)
        .await?;

    // `create_table_if_not_exists` never changes a table that already exists,
    // so these columns reach the live tables only by ALTER TABLE. The writer
    // serializes against the live schema and drops fields it lacks, so a
    // missing column would lose its values without an error.
    for (table, columns) in ADDED_COLUMNS {
        require_columns(&catalog, table, columns).await?;
    }

    Ok(Writers {
        session: session_writer.boxed(),
        invalid_session: invalid_session_writer.boxed(),
        burned_session: burned_session_writer.boxed(),
        multiplier_ticket: multiplier_ticket_writer.boxed(),
        burn_event: burn_event_writer.boxed(),
    })
}

async fn require_columns(
    catalog: &helium_iceberg::Catalog,
    table: &str,
    columns: &[&str],
) -> anyhow::Result<()> {
    let live = catalog.load_table(NAMESPACE, table).await?;
    let schema = live.metadata().current_schema();
    let missing: Vec<&str> = columns
        .iter()
        .copied()
        .filter(|column| schema.field_by_name(column).is_none())
        .collect();

    anyhow::ensure!(
        missing.is_empty(),
        "{NAMESPACE}.{table} is missing columns {missing:?}; add them with ALTER TABLE before starting"
    );
    Ok(())
}
