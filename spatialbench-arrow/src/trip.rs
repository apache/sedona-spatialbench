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

use crate::conversions::{
    decimal128_array_from_iter, point_wkb_array_from_iter, to_arrow_timestamp_millis,
};
use crate::{RecordBatchIterator, DEFAULT_BATCH_SIZE};
use arrow::array::{Int64Array, RecordBatch, TimestampMillisecondArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use spatialbench::generators::{Trip, TripGenerator, TripGeneratorIterator};
use std::sync::{Arc, LazyLock, Mutex};

// Thread-safe wrapper for TripGeneratorIterator
struct ThreadSafeTripGenerator {
    generator: Mutex<TripGeneratorIterator>,
}

impl ThreadSafeTripGenerator {
    fn new(generator: TripGenerator) -> Self {
        Self {
            generator: Mutex::new(generator.iter()),
        }
    }

    fn next_batch(&self, batch_size: usize) -> Vec<Trip> {
        let mut generator = self.generator.lock().unwrap();
        generator.by_ref().take(batch_size).collect()
    }

    fn make_trips(&self, keys: impl Iterator<Item = i64>) -> Vec<Trip> {
        let generator = self.generator.lock().unwrap();
        keys.map(|key| generator.make_trip(key)).collect()
    }
}

// This is safe because we're using Mutex for synchronization
unsafe impl Send for ThreadSafeTripGenerator {}
unsafe impl Sync for ThreadSafeTripGenerator {}

pub struct TripArrow {
    generator: ThreadSafeTripGenerator,
    keys: Option<Box<dyn Iterator<Item = i64> + Send>>,
    batch_size: usize,
    schema: SchemaRef,
}

impl TripArrow {
    pub fn new(generator: TripGenerator) -> Self {
        Self {
            generator: ThreadSafeTripGenerator::new(generator),
            keys: None,
            batch_size: DEFAULT_BATCH_SIZE,
            schema: TRIP_SCHEMA.clone(),
        }
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Generates the trips with the given keys, in that order, instead of the
    /// trips of the generator's part
    pub fn with_keys(mut self, keys: impl Iterator<Item = i64> + Send + 'static) -> Self {
        self.keys = Some(Box::new(keys));
        self
    }
}

impl RecordBatchIterator for TripArrow {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
}

impl Iterator for TripArrow {
    type Item = RecordBatch;

    fn next(&mut self) -> Option<Self::Item> {
        // Get next rows to convert
        let rows = match &mut self.keys {
            Some(keys) => self.generator.make_trips(keys.take(self.batch_size)),
            None => self.generator.next_batch(self.batch_size),
        };
        if rows.is_empty() {
            return None;
        }

        // Convert column by column
        let t_tripkey = Int64Array::from_iter_values(rows.iter().map(|row| row.t_tripkey));
        let t_custkey = Int64Array::from_iter_values(rows.iter().map(|row| row.t_custkey));
        let t_driverkey = Int64Array::from_iter_values(rows.iter().map(|row| row.t_driverkey));
        let t_vehiclekey = Int64Array::from_iter_values(rows.iter().map(|row| row.t_vehiclekey));
        let t_pickuptime = TimestampMillisecondArray::from_iter_values(
            rows.iter()
                .map(|row| to_arrow_timestamp_millis(row.t_pickuptime)),
        );
        let t_dropofftime = TimestampMillisecondArray::from_iter_values(
            rows.iter()
                .map(|row| to_arrow_timestamp_millis(row.t_dropofftime)),
        );
        let t_fare = decimal128_array_from_iter(rows.iter().map(|row| row.t_fare));
        let t_tip = decimal128_array_from_iter(rows.iter().map(|row| row.t_tip));
        let t_totalamount = decimal128_array_from_iter(rows.iter().map(|row| row.t_totalamount));
        let t_distance = decimal128_array_from_iter(rows.iter().map(|row| row.t_distance));
        let t_pickuploc = point_wkb_array_from_iter(rows.iter().map(|row| &row.t_pickuploc));
        let t_dropoffloc = point_wkb_array_from_iter(rows.iter().map(|row| &row.t_dropoffloc));

        let batch = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![
                Arc::new(t_tripkey),
                Arc::new(t_custkey),
                Arc::new(t_driverkey),
                Arc::new(t_vehiclekey),
                Arc::new(t_pickuptime),
                Arc::new(t_dropofftime),
                Arc::new(t_fare),
                Arc::new(t_tip),
                Arc::new(t_totalamount),
                Arc::new(t_distance),
                Arc::new(t_pickuploc),
                Arc::new(t_dropoffloc),
            ],
        )
        .unwrap();

        Some(batch)
    }
}

/// Schema for the Trip table
static TRIP_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(make_trip_schema);

fn make_trip_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("t_tripkey", DataType::Int64, false),
        Field::new("t_custkey", DataType::Int64, false),
        Field::new("t_driverkey", DataType::Int64, false),
        Field::new("t_vehiclekey", DataType::Int64, false),
        Field::new(
            "t_pickuptime",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new(
            "t_dropofftime",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("t_fare", DataType::Decimal128(15, 2), false),
        Field::new("t_tip", DataType::Decimal128(15, 2), false),
        Field::new("t_totalamount", DataType::Decimal128(15, 2), false),
        Field::new("t_distance", DataType::Decimal128(15, 2), false),
        Field::new("t_pickuploc", DataType::Binary, false),
        Field::new("t_dropoffloc", DataType::Binary, false),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::UInt32Array;
    use arrow::compute::{concat_batches, take_record_batch};

    #[test]
    fn test_trips_with_keys_match_the_table() {
        let table = TripArrow::new(TripGenerator::new(0.001, 1, 1)).collect::<Vec<_>>();
        let table = concat_batches(&TRIP_SCHEMA, &table).unwrap();

        let keys = vec![6000, 17, 1, 3001, 2, 5999];
        let batches = TripArrow::new(TripGenerator::new(0.001, 1, 1))
            .with_batch_size(4)
            .with_keys(keys.clone().into_iter())
            .collect::<Vec<_>>();
        assert_eq!(batches.len(), 2);

        let rows = UInt32Array::from_iter_values(keys.iter().map(|&key| key as u32 - 1));
        let expected = take_record_batch(&table, &rows).unwrap();
        assert_eq!(concat_batches(&TRIP_SCHEMA, &batches).unwrap(), expected);
    }
}
