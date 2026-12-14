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

//! Routines to convert TPCH types to Arrow types

use arrow::array::{BinaryArray, BinaryBuilder, StringViewArray, StringViewBuilder};
use geo::{Point, Polygon};
use spatialbench::dates::TPCHDate;
use spatialbench::decimal::TPCHDecimal;
use std::fmt::Write;

/// Convert a TPCHDecimal to an Arrow Decimal(15,2)
#[inline(always)]
pub fn to_arrow_decimal(value: TPCHDecimal) -> i128 {
    // TPCH decimals are stored as i64 with 2 decimal places, so
    // we can simply convert to i128 directly
    value.into_inner() as i128
}

/// Convert a TPCH date to an Arrow Date32.
///
/// * Arrow `Date32` are days since the epoch (1970-01-01)
/// * [`TPCHDate`]s are days since MIN_GENERATE_DATE (1992-01-01)
///
/// ```
/// use chrono::NaiveDate;
/// use spatialbench::dates::TPCHDate;
/// let arrow_epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
///  let tpch_epoch = NaiveDate::from_ymd_opt(1992, 1, 1).unwrap();
/// // the difference between the two epochs is 8035 days
/// let day_offset = (tpch_epoch - arrow_epoch).num_days();
/// let day_offset: i32 = day_offset.try_into().unwrap();
///  assert_eq!(day_offset, TPCHDate::UNIX_EPOCH_OFFSET);
/// ```
#[inline(always)]
pub fn to_arrow_date32(value: TPCHDate) -> i32 {
    value.to_unix_epoch()
}

/// Convert a TPCH date to an Arrow Timestamp (milliseconds since Unix epoch)
#[inline(always)]
pub fn to_arrow_timestamp_millis(value: TPCHDate) -> i64 {
    value.to_unix_epoch_seconds() * 1000
}

/// Converts an iterator of TPCH decimals to an Arrow Decimal128Array
pub fn decimal128_array_from_iter<I>(values: I) -> arrow::array::Decimal128Array
where
    I: Iterator<Item = TPCHDecimal>,
{
    let values = values.map(to_arrow_decimal);
    arrow::array::Decimal128Array::from_iter_values(values)
        .with_precision_and_scale(15, 5)
        // safe to unwrap because 15,2 is within the valid range for Decimal128 (38)
        .unwrap()
}

/// Converts an iterator of displayable values to an Arrow StringViewArray
///
/// This results in an extra copy of the data, which could be avoided for some types
pub fn string_view_array_from_display_iter<I>(values: I) -> StringViewArray
where
    I: Iterator<Item: std::fmt::Display>,
{
    let mut buffer = String::new();
    let values = values.into_iter();
    let size_hint = values.size_hint().0;
    let mut builder = StringViewBuilder::with_capacity(size_hint);
    for v in values {
        buffer.clear();
        write!(&mut buffer, "{v}").unwrap();
        builder.append_value(&buffer);
    }
    builder.finish()
}

/// WKB byte order marker for little endian.
const WKB_LITTLE_ENDIAN: u8 = 1;
/// WKB geometry type of a 2D point.
const WKB_POINT: u32 = 1;
/// WKB geometry type of a 2D polygon.
const WKB_POLYGON: u32 = 3;
/// Length of the WKB of a 2D point: byte order, type, x and y.
const POINT_WKB_LEN: usize = 1 + 4 + 8 + 8;

/// Converts an iterator of points to an Arrow BinaryArray of WKB
///
/// Writes the same bytes as geozero's `to_wkb(CoordDimensions::xy())`, without
/// allocating for each point.
pub fn point_wkb_array_from_iter<'a, I>(points: I) -> BinaryArray
where
    I: Iterator<Item = &'a Point>,
{
    let size_hint = points.size_hint().0;
    let mut builder = BinaryBuilder::with_capacity(size_hint, size_hint * POINT_WKB_LEN);
    for point in points {
        let mut wkb = [0u8; POINT_WKB_LEN];
        wkb[0] = WKB_LITTLE_ENDIAN;
        wkb[1..5].copy_from_slice(&WKB_POINT.to_le_bytes());
        wkb[5..13].copy_from_slice(&point.x().to_le_bytes());
        wkb[13..21].copy_from_slice(&point.y().to_le_bytes());
        builder.append_value(wkb);
    }
    builder.finish()
}

/// Converts an iterator of polygons to an Arrow BinaryArray of WKB
///
/// Writes the same bytes as geozero's `to_wkb(CoordDimensions::xy())`: the
/// exterior ring, then the interior rings.
pub fn polygon_wkb_array_from_iter<'a, I>(polygons: I) -> BinaryArray
where
    I: Iterator<Item = &'a Polygon>,
{
    let mut buffer = Vec::new();
    let size_hint = polygons.size_hint().0;
    let mut builder = BinaryBuilder::with_capacity(size_hint, 0);
    for polygon in polygons {
        buffer.clear();
        buffer.push(WKB_LITTLE_ENDIAN);
        buffer.extend_from_slice(&WKB_POLYGON.to_le_bytes());
        let ring_count = 1 + polygon.interiors().len() as u32;
        buffer.extend_from_slice(&ring_count.to_le_bytes());
        for ring in std::iter::once(polygon.exterior()).chain(polygon.interiors()) {
            buffer.extend_from_slice(&(ring.0.len() as u32).to_le_bytes());
            for coord in &ring.0 {
                buffer.extend_from_slice(&coord.x.to_le_bytes());
                buffer.extend_from_slice(&coord.y.to_le_bytes());
            }
        }
        builder.append_value(&buffer);
    }
    builder.finish()
}

// test to ensure that the conversion functions are correct
#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use geo::{polygon, Geometry};
    use geozero::{CoordDimensions, ToWkb};
    use spatialbench::dates::MIN_GENERATE_DATE;

    #[test]
    fn test_point_wkb_matches_geozero() {
        let points = [
            Point::new(-122.4194, 37.7749),
            Point::new(0.0, -0.0),
            Point::new(f64::MIN_POSITIVE, 180.0),
        ];
        let array = point_wkb_array_from_iter(points.iter());
        assert_eq!(array.len(), points.len());
        for (i, point) in points.iter().enumerate() {
            let expected = Geometry::Point(*point)
                .to_wkb(CoordDimensions::xy())
                .unwrap();
            assert_eq!(array.value(i), expected.as_slice());
        }
    }

    #[test]
    fn test_polygon_wkb_matches_geozero() {
        let polygons = [
            polygon![
                (x: 0.0, y: 0.0),
                (x: 1.5, y: 0.0),
                (x: 1.5, y: -2.25),
                (x: 0.0, y: 0.0),
            ],
            polygon!(
                exterior: [(x: 0.0, y: 0.0), (x: 10.0, y: 0.0), (x: 10.0, y: 10.0), (x: 0.0, y: 10.0)],
                interiors: [
                    [(x: 1.0, y: 1.0), (x: 2.0, y: 1.0), (x: 2.0, y: 2.0)],
                    [(x: 5.0, y: 5.0), (x: 6.0, y: 5.0), (x: 6.0, y: 6.0)],
                ],
            ),
        ];
        let array = polygon_wkb_array_from_iter(polygons.iter());
        assert_eq!(array.len(), polygons.len());
        for (i, polygon) in polygons.iter().enumerate() {
            let expected = Geometry::Polygon(polygon.clone())
                .to_wkb(CoordDimensions::xy())
                .unwrap();
            assert_eq!(array.value(i), expected.as_slice());
        }
    }

    #[test]
    fn test_to_arrow_decimal() {
        let value = TPCHDecimal::new(123456789);
        assert_eq!(to_arrow_decimal(value), 123456789);
    }

    #[test]
    fn test_to_arrow_timestamp_millis() {
        let value = TPCHDate::new(MIN_GENERATE_DATE, 0, 0, 0);
        assert_eq!(to_arrow_timestamp_millis(value), 694224000000);

        let value = TPCHDate::new(MIN_GENERATE_DATE + 100, 0, 0, 0);
        assert_eq!(to_arrow_timestamp_millis(value), 702864000000);

        let value = TPCHDate::new(MIN_GENERATE_DATE + 1234, 0, 0, 0);
        assert_eq!(to_arrow_timestamp_millis(value), 800841600000);
    }
}
