// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use anyhow::Result;
use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use arrow::compute::{concat_batches, sort_to_indices, take_record_batch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use std::sync::Arc;

/// Rows in each batch that is passed to the Parquet writer.
const BATCH_ROWS: usize = 8192;

/// Schema of the zone table.
///
/// `z_name` is `Utf8`, unlike the other text columns. Parquet files store this
/// schema, so changing the type would change their bytes.
pub fn zone_schema() -> SchemaRef {
    let text = |name| Field::new(name, DataType::Utf8View, false);
    Arc::new(Schema::new(vec![
        Field::new("z_zonekey", DataType::Int64, false),
        text("z_gersid"),
        text("z_country"),
        text("z_region"),
        Field::new("z_name", DataType::Utf8, false),
        text("z_subtype"),
        Field::new("z_boundary", DataType::BinaryView, true),
    ]))
}

/// Schema of the zone table before its rows are numbered: [`zone_schema`]
/// without `z_zonekey`.
pub fn unnumbered_schema() -> SchemaRef {
    Arc::new(Schema::new(zone_schema().fields()[1..].to_vec()))
}

/// Sorts the zones by `z_gersid`, which is unique, and numbers them from 1 in
/// that order as `z_zonekey`.
pub fn number_zones(zones: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    // Boundaries are in a view array, so this moves 16 byte views and does not
    // copy the boundaries themselves.
    let zones = concat_batches(&unnumbered_schema(), zones)?;
    let order = sort_to_indices(zones.column(0), None, None)?;

    (0..order.len())
        .step_by(BATCH_ROWS)
        .map(|start| {
            let end = order.len().min(start + BATCH_ROWS);
            let rows = take_record_batch(&zones, &order.slice(start, end - start))?;
            let keys = Int64Array::from_iter_values(start as i64 + 1..=end as i64);
            let mut columns: Vec<ArrayRef> = vec![Arc::new(keys)];
            columns.extend_from_slice(rows.columns());
            Ok(RecordBatch::try_new(zone_schema(), columns)?)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{AsArray, BinaryViewArray, StringArray, StringViewArray};
    use arrow::datatypes::Int64Type;

    /// Returns a batch of zones whose other columns hold the id, so a test can
    /// see that they moved together.
    fn zones(ids: &[String]) -> RecordBatch {
        let text = || -> ArrayRef { Arc::new(StringViewArray::from_iter_values(ids)) };
        let name = Arc::new(StringArray::from_iter_values(ids));
        let boundary = Arc::new(BinaryViewArray::from_iter_values(ids));
        let columns = vec![text(), text(), text(), name, text(), boundary];
        RecordBatch::try_new(unnumbered_schema(), columns).unwrap()
    }

    #[test]
    fn zones_are_numbered_in_id_order() {
        // 7919 is prime, so this visits every id once, out of order.
        let total = 2 * BATCH_ROWS + 1;
        let ids: Vec<_> = (0..total)
            .map(|i| format!("{:08}", i * 7919 % total))
            .collect();
        let batches = number_zones(&[zones(&ids[..5000]), zones(&ids[5000..])]).unwrap();

        let rows: Vec<_> = batches.iter().map(|b| b.num_rows()).collect();
        assert_eq!(rows, [BATCH_ROWS, BATCH_ROWS, 1]);

        let table = concat_batches(&zone_schema(), &batches).unwrap();
        let keys = table.column(0).as_primitive::<Int64Type>();
        assert!(keys.values().iter().copied().eq(1..=total as i64));
        let sorted: Vec<_> = (0..total).map(|i| format!("{i:08}")).collect();
        let columns = table.project(&[1, 2, 3, 4, 5, 6]).unwrap();
        assert_eq!(columns, zones(&sorted));
    }
}
