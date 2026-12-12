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

//! Integration tests that run the `spatialbench-cli` binary.
//!
//! Cargo builds this directory as one test binary, `cli_integration`, with one
//! module per area of the CLI. Run one module with a test filter, for example:
//!
//! ```shell
//! cargo test -p spatialbench-cli --test cli_integration -- parts::
//! ```

mod args;
mod digests;
mod file_size;
mod geoparquet;
mod overwrite;
mod parquet_output;
mod parts;
mod s3;
mod sort;
