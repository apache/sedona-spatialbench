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

//! Generate Spatial Bench data as Arrow RecordBatches
//!
//! This crate provides generators for Spatial Bench tables that directly produces
//! Arrow [`RecordBatch`]es. This is significantly faster than generating TBL or CSV
//! files and then parsing them into Arrow.
//!
//! # Example
//! ```
//! # use spatialbench::generators::TripGenerator;
//! # use spatialbench_arrow::TripArrow;
//! # use arrow::util::pretty::pretty_format_batches;
//! // Create a SF=0.01 generator for the LineItem table
//! let generator = TripGenerator::new(0.01, 1, 1);
//! let mut arrow_generator = TripArrow::new(generator)
//!   .with_batch_size(10);
//! // The generator is a Rust iterator, producing RecordBatch
//! let batch = arrow_generator.next().unwrap();
//! // compare the output by pretty printing it
//! let formatted_batches = pretty_format_batches(&[batch]).unwrap().to_string();
//! assert_eq!(formatted_batches.lines().collect::<Vec<_>>(), vec![
//!   "+-----------+-----------+-------------+--------------+---------------------+---------------------+--------+-------+---------------+------------+--------------------------------------------+--------------------------------------------+",
//!   "| t_tripkey | t_custkey | t_driverkey | t_vehiclekey | t_pickuptime        | t_dropofftime       | t_fare | t_tip | t_totalamount | t_distance | t_pickuploc                                | t_dropoffloc                               |",
//!   "+-----------+-----------+-------------+--------------+---------------------+---------------------+--------+-------+---------------+------------+--------------------------------------------+--------------------------------------------+",
//!   "| 1         | 16        | 5           | 1            | 1997-01-19T18:18:03 | 1997-01-19T18:51:56 | 0.03   | 0.00  | 0.03          | 0.01       | 01010000006d7a8fb44daa354042bc1dfd09fc1f40 | 01010000006ca862748aa7354060ac6f6072ff1f40 |",
//!   "| 2         | 25        | 2           | 1            | 1992-07-13T22:14:06 | 1992-07-13T22:28:07 | 0.01   | 0.00  | 0.01          | 0.00       | 010100000016b6b57103a65740a84af17743a93d40 | 010100000043fab340b7a5574052a21d1e5fa93d40 |",
//!   "| 3         | 271       | 3           | 1            | 1993-02-03T04:22:08 | 1993-02-03T05:37:47 | 0.04   | 0.01  | 0.06          | 0.02       | 01010000006789aa6c336e5b40e8600acac5d40240 | 0101000000431d35aa3c6f5b4072c1d7df2bad0240 |",
//!   "| 4         | 151       | 3           | 1            | 1992-07-15T03:41:30 | 1992-07-15T03:41:30 | 0.00   | 0.00  | 0.00          | 0.00       | 01010000000111c92d79114cc0a4d72cb85be645c0 | 0101000000c8cdd32d79114cc06c9437b85be645c0 |",
//!   "| 5         | 299       | 5           | 1            | 1994-03-26T00:10:52 | 1994-03-26T01:39:47 | 0.05   | 0.00  | 0.05          | 0.02       | 010100000060a4cede84bd4dc0020724c9c2db29c0 | 0101000000dd9a534db9ba4dc00646c10080d129c0 |",
//!   "| 6         | 113       | 3           | 1            | 1994-05-29T02:26:27 | 1994-05-29T04:20:41 | 0.07   | 0.01  | 0.09          | 0.03       | 010100000044c25fe27ba7234035b891d80c55e43f | 01010000000934d8d479a42340b0c58fad3e89e53f |",
//!   "| 7         | 206       | 3           | 1            | 1996-12-16T13:01:28 | 1996-12-16T14:12:47 | 0.05   | 0.00  | 0.06          | 0.02       | 0101000000012b99f9b45c5a40ce5864d6b36a4340 | 0101000000faab5327185e5a40668c8b7af36b4340 |",
//!   "| 8         | 173       | 2           | 1            | 1998-11-21T11:55:52 | 1998-11-21T13:54:43 | 0.10   | 0.00  | 0.11          | 0.03       | 010100000016a718efa07c5640ab6fd0c660a9f6bf | 0101000000afe411795e7b56400d9f3a773736f7bf |",
//!   "| 9         | 226       | 3           | 1            | 1993-08-28T07:16:17 | 1993-08-28T07:51:16 | 0.02   | 0.00  | 0.02          | 0.01       | 01010000006de62daac78649c0327b2f7793b51640 | 01010000008f4c6eb1ae8549c0bb543a92aabd1640 |",
//!   "| 10        | 197       | 1           | 1            | 1993-11-18T06:32:27 | 1993-11-18T06:37:30 | 0.00   | 0.00  | 0.00          | 0.00       | 01010000002098151d58e759403f051b3279d43c40 | 01010000006ab2d2e670e75940eb8ec536a9d43c40 |",
//!   "+-----------+-----------+-------------+--------------+---------------------+---------------------+--------+-------+---------------+------------+--------------------------------------------+--------------------------------------------+"
//! ]);
//! ```

mod building;
pub mod conversions;
mod customer;
mod driver;
mod trip;
mod vehicle;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
pub use building::BuildingArrow;
pub use customer::CustomerArrow;
pub use driver::DriverArrow;
pub use trip::TripArrow;
pub use vehicle::VehicleArrow;

/// Iterator of Arrow [`RecordBatch`] that also knows its schema
pub trait RecordBatchIterator: Iterator<Item = RecordBatch> + Send {
    fn schema(&self) -> &SchemaRef;
}

/// The default number of rows in each Batch
pub const DEFAULT_BATCH_SIZE: usize = 8 * 1000;
