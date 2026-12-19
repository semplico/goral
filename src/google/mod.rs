pub mod datavalue;
pub mod sheet;
pub mod spreadsheet;
use crate::HOST_ID_CHARS_LIMIT;
use crate::rules::{RULES_LOG_NAME, rules_dropdowns};
use chrono::{DateTime, Utc};
use google_sheets4::FieldMask;
use google_sheets4::api::Sheet as GoogleSheet;
use google_sheets4::api::{
    AddSheetRequest, AppendCellsRequest, BasicFilter, BooleanCondition, CellData, Color,
    ColorStyle, ConditionValue, CreateDeveloperMetadataRequest, DataFilter, DataValidationRule,
    DeleteDimensionRequest, DeleteSheetRequest, DeveloperMetadata, DeveloperMetadataLocation,
    DeveloperMetadataLookup, DimensionRange, GridProperties, GridRange, Request, RowData,
    SetBasicFilterRequest, SetDataValidationRequest, SheetProperties, UpdateCellsRequest,
    UpdateDeveloperMetadataRequest,
};
use serde_json::Value;
use sheet::{Dropdown, SheetType, TabColorRGB, prepare_sheet_title};
use sheet::{
    Header, KEYS_DELIMITER, METADATA_CREATED_AT, METADATA_HOST_ID_KEY, METADATA_KEYS,
    METADATA_LOG_NAME, METADATA_ROW_COUNT, METADATA_SERVICE_KEY, METADATA_UPDATED_AT,
    generate_metadata_id,
};
pub use spreadsheet::{GOOGLE_SPREADSHEET_MAXIMUM_CELLS, SpreadsheetAPI, get_google_auth};
use std::collections::HashMap;
use std::fmt;
use std::ops::AddAssign;
use std::str::FromStr;
use std::time::Duration;

pub const DEFAULT_FONT: &str = "Verdana";
pub const DEFAULT_FONT_TEXT: &str = "Courier New";

// After this number of consecutive failures the rows are dropped
// so that a batch which is always rejected neither blocks a service
// nor accumulates in memory
pub const MAX_APPEND_ATTEMPTS: u8 = 3;

#[derive(Debug, PartialEq, Eq)]
enum Cleanup {
    Truncate(u32, u32),
    Delete,
}

pub type TableId = i32;

pub struct Table {
    columns: Vec<String>,
    id: TableId,
    used_rows: u32,               // actually used rows, even empty ones
    used_columns: u32,            // actually used rows, even empty ones
    rows_count: u32,              // rows count by goral service without rows_to_add
    rows_to_add: Vec<RowData>,    // rows to be added (without a header, see `header_row`)
    rows_in_flight: Vec<RowData>, // rows sent to Google without a confirmed result
    failed_attempts: u8,          // consecutive failures to append
    rows_to_add_temp: u32,        // count of rows to be added after successful execution
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    host: String,
    service: String,
    name: String,
    title: String,
    tab_color_rgb: TabColorRGB,
    to_create: bool,
    to_cleanup: Option<Cleanup>,
}

impl fmt::Debug for Table {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Table")
            .field("title", &self.title)
            .field("id", &self.id)
            .field("columns", &self.columns)
            .field("created_at", &self.created_at)
            .field("updated_at", &self.updated_at)
            .field("used_rows", &self.used_rows)
            .field("used_columns", &self.used_columns)
            .field("rows_count", &self.rows_count)
            .field("rows_to_add_count", &self.rows_to_add_count())
            .field("to_create", &self.to_create)
            .field("to_cleanup", &self.to_cleanup)
            .finish()
    }
}

impl Table {
    pub fn plan_to_create(
        host_id: &str,
        service: &str,
        tab_color_rgb: TabColorRGB,
        datarow: &datavalue::Datarow,
    ) -> Self {
        let timestamp = Utc::now();
        let columns = datarow.columns();
        let sheet_id = datarow.sheet_id();
        let title =
            prepare_sheet_title(host_id, service, datarow.log_name(), &timestamp, &sheet_id);
        let name = datarow.log_name().to_string();
        Self {
            columns,
            id: sheet_id,
            used_rows: 0,
            used_columns: 0,
            rows_count: 0,
            rows_to_add: vec![],
            rows_in_flight: vec![],
            failed_attempts: 0,
            rows_to_add_temp: 0,
            created_at: timestamp,
            updated_at: timestamp,
            host: host_id.to_string(),
            service: service.to_string(),
            name,
            title,
            to_create: true,
            to_cleanup: None,
            tab_color_rgb,
        }
    }

    fn header_row(&self) -> RowData {
        let header_values: Vec<CellData> = self
            .columns
            .iter()
            .map(|c| Header::new(c.clone()).into())
            .collect();
        RowData {
            values: Some(header_values),
        }
    }

    pub fn plan_to_recreate(&mut self) {
        self.to_create = true;
        self.to_cleanup = None;
        self.used_rows = 0;
        self.used_columns = 0;
        self.rows_count = 0;
    }

    pub fn plan_to_delete(&mut self) {
        self.to_cleanup = Some(Cleanup::Delete);
    }

    // Plans deletion of the oldest rows.
    // Truncation is executed before pending rows are appended and Google forbids
    // deleting all non-frozen rows, so only already existing rows are considered
    // and the header with at least one row are always kept.
    pub fn plan_to_truncate(&mut self, rows_to_delete: u32) {
        let deletable_rows = self.used_rows.min(self.rows_count).saturating_sub(2);
        let rows_to_delete = rows_to_delete.min(deletable_rows);
        if rows_to_delete > 0 {
            self.to_cleanup = Some(Cleanup::Truncate(1, 1 + rows_to_delete));
        }
    }

    // returns a potential row to be inserted
    pub fn plan_to_append(&mut self, mut datarow: datavalue::Datarow) -> u32 {
        datarow.sort_by_keys(&self.columns);
        self.rows_to_add.push(datarow.into());
        self.rows_count + self.rows_to_add_count()
    }

    // after successful execution
    pub fn post_execution(&mut self) {
        if self.rows_to_add_temp > 0 {
            self.to_create = false; // the table has been created
        }
        self.rows_count += self.rows_to_add_temp;
        self.rows_to_add_temp = 0; // the new rows have been appended
        self.rows_in_flight.clear();
        self.failed_attempts = 0;
        self.to_cleanup = None; // the table has been cleaned up
        assert!(self.rows_to_add.is_empty());
    }

    // after failed execution
    pub fn post_failure(&mut self, keep_rows: bool) {
        self.rows_to_add_temp = 0;
        if self.rows_in_flight.is_empty() {
            return;
        }
        self.failed_attempts += 1;
        // example rules are planned anew before every append
        if !keep_rows || self.name == RULES_LOG_NAME {
            self.discard_in_flight();
        } else if self.failed_attempts >= MAX_APPEND_ATTEMPTS {
            tracing::error!(
                "{} rows for `{}` are dropped after {} failed attempts to append",
                self.rows_in_flight.len(),
                self.title,
                self.failed_attempts
            );
            self.discard_in_flight();
        }
    }

    pub fn discard_in_flight(&mut self) {
        self.rows_in_flight.clear();
        self.failed_attempts = 0;
    }

    // drop all rows which haven't been appended
    pub fn discard_pending(&mut self) {
        self.rows_to_add.clear();
        self.discard_in_flight();
    }

    // return rows of a failed append back to be added before the newer ones
    pub fn restore_in_flight(&mut self) {
        let mut rows = std::mem::take(&mut self.rows_in_flight);
        rows.append(&mut self.rows_to_add);
        self.rows_to_add = rows;
    }

    // including a header row for a table to be created.
    // A table without data isn't created as Google requires at least one non-frozen row
    pub fn rows_to_add_count(&self) -> u32 {
        let data_rows = self.rows_in_flight.len() + self.rows_to_add.len();
        let header_rows = usize::from(self.to_create && data_rows > 0);
        (header_rows + data_rows)
            .try_into()
            .expect("assert: rows to add count fits u32")
    }

    pub fn id(&self) -> &TableId {
        &self.id
    }

    pub fn to_be_created(&self) -> bool {
        self.to_create
    }

    pub fn to_be_cleaned(&self) -> bool {
        self.to_cleanup.is_some()
    }

    pub fn to_be_deleted(&self) -> bool {
        self.to_cleanup == Some(Cleanup::Delete)
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    #[cfg(test)]
    pub fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }

    pub fn updated_at(&self) -> DateTime<Utc> {
        self.updated_at
    }

    pub fn service(&self) -> &str {
        &self.service
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    pub fn cells_to_be_used(&self) -> u32 {
        self.rows_to_be_used() * self.columns_to_be_used()
    }

    #[cfg(test)]
    pub fn rows_count(&self) -> u32 {
        self.rows_count
    }

    pub fn rows_to_be_used(&self) -> u32 {
        self.used_rows + self.rows_to_add_count()
    }

    pub fn columns_to_be_used(&self) -> u32 {
        self.used_columns.max(
            self.columns
                .len()
                .try_into()
                .expect("assert: number of table columns fits u32"),
        )
    }

    pub fn used_rows(&self) -> u32 {
        self.used_rows
    }

    pub fn used_columns(&self) -> u32 {
        self.used_columns
    }

    pub fn api_requests(&mut self) -> Vec<Request> {
        // take out accumulated rows
        self.rows_to_add_temp = self.rows_to_add_count();
        let mut rows_to_add = std::mem::take(&mut self.rows_to_add);

        if self.name == RULES_LOG_NAME && !self.to_create {
            // we don't append for existing rules table
            // but it is important to collect rules with `plan_to_append`
            // in case the rules table is deleted to recreate it
            return vec![];
        }

        if self.to_create && rows_to_add.is_empty() {
            return vec![];
        }

        // keep a copy in case of a failure
        self.rows_in_flight = rows_to_add.clone();
        if self.to_create {
            rows_to_add.insert(0, self.header_row());
        }

        if let Some(Cleanup::Delete) = self.to_cleanup {
            return vec![Request {
                delete_sheet: Some(DeleteSheetRequest {
                    sheet_id: Some(self.id),
                }),
                ..Default::default()
            }];
        }

        let mut requests = vec![];
        let column_count: i32 = self
            .columns
            .len()
            .try_into()
            .expect("assert: columns count fits i32");
        let rows_count: i32 = self
            .rows_count
            .try_into()
            .expect("assert: rows count fits i32");
        let new_rows_count: i32 = rows_to_add
            .len()
            .try_into()
            .expect("assert: new rows count fits i32");
        let mut total_rows_count = rows_count + new_rows_count;
        let mut existing_rows_count: i32 = self
            .used_rows
            .try_into()
            .expect("assert: used rows count fits i32");

        if let Some(Cleanup::Truncate(start_index, end_index)) = self.to_cleanup {
            let start_index: i32 = start_index
                .try_into()
                .expect("assert: truncate start_index fits i32");
            let end_index: i32 = end_index
                .try_into()
                .expect("assert: truncate end_index fits i32");

            let rows_to_remove_count = end_index - start_index;
            total_rows_count -= rows_to_remove_count;
            existing_rows_count -= rows_to_remove_count;

            requests.push(Request {
                delete_dimension: Some(DeleteDimensionRequest {
                    range: Some(DimensionRange {
                        sheet_id: Some(self.id),
                        dimension: Some("ROWS".to_string()),
                        start_index: Some(start_index),
                        end_index: Some(end_index),
                    }),
                }),
                ..Default::default()
            });
        }

        if self.to_create {
            let grid_properties = GridProperties {
                column_count: Some(column_count),
                row_count: Some(total_rows_count),
                frozen_row_count: Some(1),
                ..Default::default()
            };

            requests.push(Request {
                add_sheet: Some(AddSheetRequest {
                    properties: Some(SheetProperties {
                        sheet_id: Some(self.id),
                        hidden: Some(false),
                        sheet_type: Some(SheetType::Grid.to_string()),
                        grid_properties: Some(grid_properties),
                        title: Some(self.title.clone()),
                        tab_color_style: Some(ColorStyle {
                            rgb_color: Some(Color {
                                alpha: Some(0.0),
                                red: Some(self.tab_color_rgb.0),
                                green: Some(self.tab_color_rgb.1),
                                blue: Some(self.tab_color_rgb.2),
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }),
                ..Default::default()
            });
            let range = GridRange {
                sheet_id: Some(self.id),
                start_row_index: Some(0),
                end_row_index: Some(total_rows_count),
                start_column_index: Some(0),
                end_column_index: Some(column_count),
            };

            requests.push(Request {
                update_cells: Some(UpdateCellsRequest {
                    fields: Some(
                        FieldMask::from_str("userEnteredValue,userEnteredFormat")
                            .expect("assert: field mask can be constructed from static str"),
                    ),
                    range: Some(range),
                    rows: Some(rows_to_add),
                    ..Default::default()
                }),
                ..Default::default()
            });

            if self.name == RULES_LOG_NAME {
                for dropdown in rules_dropdowns() {
                    let Dropdown {
                        values,
                        column_index,
                    } = dropdown;
                    requests.push(Request {
                        set_data_validation: Some(SetDataValidationRequest {
                            rule: Some(DataValidationRule {
                                condition: Some(BooleanCondition {
                                    type_: Some("ONE_OF_LIST".to_string()),
                                    values: Some(
                                        values
                                            .into_iter()
                                            .map(|v| ConditionValue {
                                                user_entered_value: Some(v),
                                                ..Default::default()
                                            })
                                            .collect(),
                                    ),
                                }),
                                show_custom_ui: Some(true),
                                strict: Some(true),
                                ..Default::default()
                            }),
                            range: Some(GridRange {
                                sheet_id: Some(self.id),
                                start_row_index: Some(1),
                                start_column_index: Some(i32::from(column_index)),
                                end_column_index: Some(i32::from(column_index) + 1),
                                ..Default::default()
                            }),
                            filtered_rows_included: None,
                        }),
                        ..Default::default()
                    });
                }
            }

            let metadata = [
                (METADATA_HOST_ID_KEY, self.host.clone()),
                (METADATA_SERVICE_KEY, self.service.clone()),
                (METADATA_LOG_NAME, self.name.clone()),
                (METADATA_KEYS, self.columns.join(KEYS_DELIMITER)),
                (METADATA_ROW_COUNT, total_rows_count.to_string()),
                (METADATA_CREATED_AT, self.created_at.to_rfc3339()),
                (METADATA_UPDATED_AT, self.updated_at.to_rfc3339()),
            ]
            .into_iter()
            .map(|(k, v)| DeveloperMetadata {
                metadata_id: Some(generate_metadata_id(k, self.id)),
                location: Some(DeveloperMetadataLocation {
                    sheet_id: Some(self.id),
                    ..Default::default()
                }),
                metadata_key: Some(k.to_string()),
                metadata_value: Some(v),
                visibility: Some("PROJECT".to_string()),
            });

            for m in metadata {
                requests.push(Request {
                    create_developer_metadata: Some(CreateDeveloperMetadataRequest {
                        developer_metadata: Some(m),
                    }),
                    ..Default::default()
                })
            }
        } else if self.name != RULES_LOG_NAME {
            // We update only for append case
            // For truncation we don't update to prevent bumping old sheets up
            let take = if self.rows_to_add_temp > 0 {
                self.updated_at = Utc::now();
                2
            } else {
                1
            };
            // For truncation case - only rows count update
            let metadata = [
                (METADATA_ROW_COUNT, total_rows_count.to_string()),
                (METADATA_UPDATED_AT, self.updated_at.to_rfc3339()),
            ];

            for (k, v) in metadata.into_iter().take(take) {
                requests.push(Request {
                    update_developer_metadata: Some(UpdateDeveloperMetadataRequest {
                        developer_metadata: Some(DeveloperMetadata {
                            metadata_value: Some(v),
                            ..Default::default()
                        }),
                        data_filters: Some(vec![DataFilter {
                            developer_metadata_lookup: Some(DeveloperMetadataLookup {
                                metadata_id: Some(generate_metadata_id(k, self.id)),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }]),
                        fields: Some(
                            FieldMask::from_str("metadataValue")
                                .expect("assert: field mask can be constructed from static str"),
                        ),
                    }),
                    ..Default::default()
                })
            }
            if self.rows_to_add_temp > 0 {
                requests.push(Request {
                    append_cells: Some(AppendCellsRequest {
                        fields: Some(
                            FieldMask::from_str("userEnteredValue,userEnteredFormat")
                                .expect("assert: field mask can be constructed from static str"),
                        ),
                        sheet_id: Some(self.id),
                        rows: Some(rows_to_add),
                        table_id: None,
                    }),
                    ..Default::default()
                });
            }
        }

        // Add a per column filters
        let filter_range = GridRange {
            sheet_id: Some(self.id),
            start_row_index: Some(0),
            end_row_index: Some(total_rows_count),
            start_column_index: Some(0),
            end_column_index: None,
        };
        requests.push(Request {
            set_basic_filter: Some(SetBasicFilterRequest {
                filter: Some(BasicFilter {
                    range: Some(filter_range),
                    ..Default::default()
                }),
            }),
            ..Default::default()
        });

        // Appended rows fill empty rows first, so only the remaining empty rows are deleted.
        // At least one non-frozen row should be kept.
        let rows_to_keep = total_rows_count.max(2);
        if self.name != RULES_LOG_NAME && !self.to_create && existing_rows_count > rows_to_keep {
            // Delete empty rows after
            requests.push(Request {
                delete_dimension: Some(DeleteDimensionRequest {
                    range: Some(DimensionRange {
                        sheet_id: Some(self.id),
                        dimension: Some("ROWS".to_string()),
                        start_index: Some(rows_to_keep),
                        end_index: None,
                    }),
                }),
                ..Default::default()
            });
        }

        requests
    }
}

impl AddAssign for Table {
    // merging with another table (new version)
    fn add_assign(&mut self, mut other: Self) {
        assert!(self == &other, "assert: tables to merge are the same");
        // `updated_at` is unique for every append and is saved in the same atomic batch with rows.
        // So if it is fetched back, then the append has been applied despite the returned error
        // (e.g. connection was lost) and sending the rows again would duplicate them.
        // If the table was to be deleted but is still fetched, the batch hasn't been applied.
        if !self.to_be_deleted() && self.updated_at == other.updated_at {
            self.discard_in_flight();
        } else {
            self.restore_in_flight();
        }
        other.rows_to_add = std::mem::take(&mut self.rows_to_add);
        other.failed_attempts = self.failed_attempts;
        *self = other;
    }
}

impl TryFrom<GoogleSheet> for Table {
    type Error = &'static str;

    fn try_from(mut sheet: GoogleSheet) -> Result<Self, Self::Error> {
        let properties = sheet
            .properties
            .expect("assert: sheet properties cannot be null");
        let sheet_type: SheetType = properties
            .sheet_type
            .expect("assert: sheet type cannot be null")
            .into();
        if sheet_type != SheetType::Grid {
            return Err("sheet is not grid");
        }
        let mut metadata: HashMap<String, String> = sheet
            .developer_metadata
            .take()
            .unwrap_or_default()
            .into_iter()
            .map(|meta| {
                (
                    meta.metadata_key
                        .expect("assert: if sheet has metadata entry, it has a key"),
                    meta.metadata_value
                        .expect("assert: if sheet has metadata entry, it has a value"),
                )
            })
            .collect();

        let sheet_id = properties
            .sheet_id
            .expect("assert: sheet sheet_id cannot be null");
        let title = properties
            .title
            .expect("assert: sheet title cannot be null");

        let columns: Vec<String> = metadata
            .remove(METADATA_KEYS)
            .ok_or("meta keys is set at sheet creation")?
            .split(KEYS_DELIMITER)
            .map(|k| k.to_string())
            .collect();
        let rows_count = metadata
            .remove(METADATA_ROW_COUNT)
            .ok_or("a managed grid sheet has rows metadata")?
            .parse()
            .expect("assert: rows metadata is a non-negative integer");
        let created_at = DateTime::parse_from_rfc3339(
            metadata
                .get(METADATA_CREATED_AT)
                .ok_or("meta created_at is set at sheet creation")?,
        )
        .expect("created_at timestamp is saved in rfc3339")
        .into();
        let updated_at = DateTime::parse_from_rfc3339(
            metadata
                .get(METADATA_UPDATED_AT)
                .ok_or("meta updated_at is set at sheet creation")?,
        )
        .expect("updated_at timestamp is saved in rfc3339")
        .into();
        let host = metadata
            .remove(METADATA_HOST_ID_KEY)
            .ok_or("meta host is set at sheet creation")?;
        let service = metadata
            .remove(METADATA_SERVICE_KEY)
            .ok_or("meta service is set at sheet creation")?;
        let name = metadata
            .remove(METADATA_LOG_NAME)
            .ok_or("meta name is set at sheet creation")?;
        let tab_color_rgb = properties
            .tab_color_style
            .and_then(|tcs| tcs.rgb_color)
            .map(|rgb_color| {
                (
                    rgb_color.red.unwrap_or(0.0),
                    rgb_color.green.unwrap_or(0.0),
                    rgb_color.blue.unwrap_or(0.0),
                )
            })
            .unwrap_or((0.0, 0.0, 0.0));
        Ok(Self {
            columns,
            id: sheet_id,
            used_rows: properties
                .grid_properties
                .as_ref()
                .and_then(|gp| gp.row_count)
                .expect("assert: grid sheet has rows")
                .try_into()
                .expect("assert: row count fits u32"),
            used_columns: properties
                .grid_properties
                .as_ref()
                .and_then(|gp| gp.column_count)
                .expect("assert: grid sheet has columns")
                .try_into()
                .expect("assert: column count fits u32"),
            rows_count,
            rows_to_add: vec![],
            rows_in_flight: vec![],
            failed_attempts: 0,
            rows_to_add_temp: 0,
            created_at,
            updated_at,
            host,
            service,
            name,
            title,
            to_create: false,
            to_cleanup: None,
            tab_color_rgb,
        })
    }
}

impl PartialEq for Table {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl Eq for Table {}

pub fn validate_host_id(host_id: &str) -> Result<(), String> {
    if host_id.chars().count() > HOST_ID_CHARS_LIMIT {
        return Err(format!(
            "host id should be no more than {HOST_ID_CHARS_LIMIT} characters"
        ));
    }
    Ok(())
}

pub struct Storage {
    google: SpreadsheetAPI,
    host_id: String,
}

impl Storage {
    pub fn new(host_id: String, google: SpreadsheetAPI) -> Self {
        if let Err(e) = validate_host_id(&host_id) {
            panic!("{e}");
        }
        Self { host_id, google }
    }

    pub fn table_row_url(&self, spreadsheet_id: &str, sheet_id: TableId, row: u32) -> String {
        self.google.sheet_row_url(spreadsheet_id, sheet_id, row)
    }

    pub fn host_id(&self) -> &str {
        &self.host_id
    }

    pub fn base_url(&self, spreadsheet_id: &str) -> String {
        self.google.spreadsheet_baseurl(spreadsheet_id)
    }

    pub async fn execute_plan(
        &self,
        spreadsheet_id: &str,
        tables: &mut HashMap<TableId, Table>,
    ) -> Result<(), StorageError> {
        let requests: Vec<Request> = tables.values_mut().flat_map(|t| t.api_requests()).collect();
        if requests.is_empty() {
            // Google rejects empty batches
            return Ok(());
        }

        self.google.crud_sheets(spreadsheet_id, requests).await?;
        Ok(())
    }

    pub async fn get_table(
        &self,
        spreadsheet_id: &str,
        rules_table_id: TableId,
    ) -> Result<Vec<Vec<Value>>, StorageError> {
        self.google
            .get_sheet_data(spreadsheet_id, rules_table_id)
            .await
    }

    pub async fn tables_for_service(
        &self,
        spreadsheet_id: &str,
        service: &str,
    ) -> Result<Vec<Table>, StorageError> {
        let tables = self
            .google
            .sheets_filtered(spreadsheet_id, &self.host_id, service)
            .await?;

        Ok(tables)
    }

    #[cfg(test)]
    pub async fn delete_table(&self, table_id: TableId) {
        self.google.delete_sheet(table_id).await;
    }

    // `applied` - whether the update is applied despite the returned error
    #[cfg(test)]
    pub async fn fail_next_update(&self, applied: bool) {
        self.google.fail_next_update(applied).await;
    }
}

#[derive(Debug)]
pub enum StorageError {
    Timeout(Duration),
    RetryTimeout((Duration, usize, String)),
    Retriable(String),
    NonRetriable(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use StorageError::*;
        match self {
            Timeout(duration) => write!(f, "Google API timeout {duration:?}"),
            RetryTimeout((maximum_backoff, retry, last_retry_error)) => write!(
                f,
                "Google API is unavailable ({last_retry_error}): maximum retry duration {maximum_backoff:?} is reached with {retry} retries"
            ),
            Retriable(e) | NonRetriable(e) => write!(f, "Google API: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use datavalue::{Datarow, Datavalue};

    fn datarow() -> Datarow {
        Datarow::new(
            "log_name1".to_string(),
            NaiveDate::from_ymd_opt(2023, 10, 19)
                .expect("test assert: static date")
                .and_hms_opt(0, 0, 0)
                .expect("test assert: static time"),
            vec![("key11".to_string(), Datavalue::Size(400_u64))],
        )
    }

    fn existing_table(used_rows: u32, rows_count: u32, new_rows: u32) -> Table {
        let mut row = datarow();
        row.calculate_sheet_id("host", "service");
        let mut table = Table::plan_to_create("host", "service", (0.0, 0.0, 0.0), &row);
        table.to_create = false;
        table.rows_to_add.clear();
        table.used_rows = used_rows;
        table.used_columns = 2;
        table.rows_count = rows_count;
        for _ in 0..new_rows {
            table.plan_to_append(row.clone());
        }
        table
    }

    fn deleted_ranges(table: &mut Table) -> Vec<(Option<i32>, Option<i32>)> {
        table
            .api_requests()
            .into_iter()
            .filter_map(|r| r.delete_dimension.and_then(|d| d.range))
            .map(|r| (r.start_index, r.end_index))
            .collect()
    }

    #[test]
    fn header_is_kept_after_failed_creation() {
        fn created_rows(table: &mut Table) -> Vec<RowData> {
            table
                .api_requests()
                .into_iter()
                .find_map(|r| r.update_cells.and_then(|u| u.rows))
                .expect("test assert: table is created with rows")
        }
        let mut row = datarow();
        row.calculate_sheet_id("host", "service");
        let mut table = Table::plan_to_create("host", "service", (0.0, 0.0, 0.0), &row);
        assert!(table.api_requests().is_empty(), "no data - no table");
        table.post_execution();
        assert!(table.to_be_created());

        assert_eq!(table.plan_to_append(row.clone()), 2);
        let first = created_rows(&mut table);
        table.post_failure(true);
        assert_eq!(table.plan_to_append(row), 3);
        table.restore_in_flight();
        let second = created_rows(&mut table);
        assert_eq!(first.len(), 2);
        assert_eq!(second.len(), 3);
        assert_eq!(format!("{:?}", second[..2].to_vec()), format!("{first:?}"));
    }

    #[test]
    fn empty_rows_filled_by_append_are_not_deleted() {
        assert!(deleted_ranges(&mut existing_table(11, 10, 2)).is_empty());
        assert!(deleted_ranges(&mut existing_table(12, 10, 2)).is_empty());
    }

    #[test]
    fn surplus_empty_rows_are_deleted() {
        assert_eq!(
            deleted_ranges(&mut existing_table(20, 10, 2)),
            vec![(Some(12), None)]
        );
        // one non-frozen row is kept even if there is no data
        assert_eq!(
            deleted_ranges(&mut existing_table(20, 1, 0)),
            vec![(Some(2), None)]
        );
    }

    #[test]
    fn truncation_keeps_header_and_one_row() {
        let mut table = existing_table(20, 10, 2);
        table.plan_to_truncate(100);
        assert_eq!(
            deleted_ranges(&mut table),
            vec![(Some(1), Some(9)), (Some(4), None)]
        );

        let mut table = existing_table(2, 2, 10);
        table.plan_to_truncate(5);
        assert!(!table.to_be_cleaned());
        assert!(deleted_ranges(&mut table).is_empty());
    }
}
