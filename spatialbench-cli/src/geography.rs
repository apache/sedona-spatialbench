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

//! Geospatial statistics for Parquet `GEOGRAPHY` columns
//!
//! The `parquet` crate computes bounding boxes for `GEOMETRY` columns only. A
//! box of the vertices is too small for `GEOGRAPHY`, because a great circle
//! edge can reach a higher or lower latitude than both of its ends.

use geo_traits::{
    CoordTrait, GeometryTrait, GeometryType, LineStringTrait, MultiPolygonTrait, PolygonTrait,
};
use parquet::basic::LogicalType;
use parquet::geospatial::accumulator::{
    DefaultGeoStatsAccumulatorFactory, GeoStatsAccumulator, GeoStatsAccumulatorFactory,
};
use parquet::geospatial::bounding_box::BoundingBox;
use parquet::geospatial::statistics::GeospatialStatistics;
use parquet::schema::types::ColumnDescPtr;
use parquet_geospatial::bounding::GeometryBounder;
use parquet_geospatial::interval::{Interval, IntervalTrait};
use wkb::reader::read_wkb;

/// Degrees added to each side of a box. This is about 0.1 m, which covers
/// rounding errors and the rise of the edges that [`MIN_WIDTH`] skips.
const MARGIN: f64 = 1e-6;

/// Edges that span fewer degrees of longitude than this reach at most 1.1e-7
/// degrees past their ends. Most zone edges are this short.
const MIN_WIDTH: f64 = 0.01;

/// Adds statistics for `GEOGRAPHY` columns to those of the `parquet` crate.
pub struct GeographyStatsFactory;

impl GeoStatsAccumulatorFactory for GeographyStatsFactory {
    fn new_accumulator(&self, descr: &ColumnDescPtr) -> Box<dyn GeoStatsAccumulator> {
        match descr.logical_type_ref() {
            Some(LogicalType::Geography { .. }) => Box::new(GeographyAccumulator::new()),
            _ => DefaultGeoStatsAccumulatorFactory::default().new_accumulator(descr),
        }
    }
}

/// Collects the bounding box and the geometry types of points, polygons and
/// multipolygons in WKB.
struct GeographyAccumulator {
    /// The bounds of the vertices, and the geometry types.
    vertices: GeometryBounder,
    /// The latitudes that edges reach between their ends. Full if an edge has
    /// no known range.
    edges: Interval,
    valid: bool,
}

impl GeographyAccumulator {
    fn new() -> Self {
        Self {
            vertices: GeometryBounder::empty(),
            edges: Interval::empty(),
            valid: true,
        }
    }

    /// Adds the edges of a geometry. Returns false if its type is not supported.
    fn add_edges(&mut self, geometry: &impl GeometryTrait<T = f64>) -> bool {
        match geometry.as_type() {
            GeometryType::Point(_) => {}
            GeometryType::Polygon(polygon) => self.add_polygon(polygon),
            GeometryType::MultiPolygon(polygons) => {
                polygons.polygons().for_each(|p| self.add_polygon(&p))
            }
            _ => return false,
        }
        true
    }

    fn add_polygon(&mut self, polygon: &impl PolygonTrait<T = f64>) {
        for ring in polygon.exterior().into_iter().chain(polygon.interiors()) {
            let vertices = || ring.coords().map(|c| (c.x(), c.y()));
            for (a, b) in vertices().zip(vertices().skip(1)) {
                self.add_edge(a, b);
            }
        }
    }

    fn add_edge(&mut self, a: (f64, f64), b: (f64, f64)) {
        let width = (b.0 - a.0).abs();
        if width >= 180.0 {
            // The edge crosses a pole or the antimeridian. Every ring around a
            // pole has such an edge.
            self.edges = Interval::full();
        } else if width >= MIN_WIDTH {
            if let Some(lat) = extreme_latitude(a, b) {
                self.edges.update_value(lat);
            }
        }
    }
}

impl GeoStatsAccumulator for GeographyAccumulator {
    fn is_valid(&self) -> bool {
        self.valid
    }

    fn update_wkb(&mut self, wkb: &[u8]) {
        self.valid = self.valid
            && self.vertices.update_wkb(wkb).is_ok()
            && read_wkb(wkb).is_ok_and(|geometry| self.add_edges(&geometry));
    }

    fn finish(&mut self) -> Option<Box<GeospatialStatistics>> {
        let Self {
            vertices,
            edges,
            valid,
        } = std::mem::replace(self, Self::new());
        let geometry_types = vertices.geometry_types();
        if !valid || geometry_types.is_empty() {
            return None;
        }
        let x = vertices.x();
        Some(Box::new(GeospatialStatistics::new(
            bounding_box(
                Interval::new(x.lo(), x.hi()),
                vertices.y().merge_interval(&edges),
            ),
            Some(geometry_types),
        )))
    }
}

/// Returns the box to write for the given range of vertices and edges, or
/// `None` if a pole is in the range, because a pole is at every longitude.
fn bounding_box(x: Interval, y: Interval) -> Option<BoundingBox> {
    let (mut x, y) = (x.expand_by(MARGIN), y.expand_by(MARGIN));
    if x.is_empty() || y.is_empty() || y.lo() <= -90.0 || y.hi() >= 90.0 {
        return None;
    }
    // -180 and 180 are the same meridian, so a box that ends at one of them
    // would miss the other. The margin must not pass them either, because
    // Parquet allows only longitudes from -180 to 180 here.
    if x.lo() <= -180.0 || x.hi() >= 180.0 {
        x = Interval::new(-180.0, 180.0);
    }
    Some(BoundingBox::new(x.lo(), x.hi(), y.lo(), y.hi()))
}

/// Returns the highest or lowest latitude of the great circle through `a` and
/// `b`, if the edge between them reaches it. The edge must span less than 180
/// degrees of longitude.
fn extreme_latitude(a: (f64, f64), b: (f64, f64)) -> Option<f64> {
    let (sin_a, cos_a) = a.1.to_radians().sin_cos();
    let (sin_b, cos_b) = b.1.to_radians().sin_cos();
    let (sin_width, cos_width) = (b.0 - a.0).to_radians().sin_cos();
    // The directions of the edge at `a` and at `b`, as parts of unequal length
    // to the north and to the east.
    let north_a = cos_a * sin_b - sin_a * cos_b * cos_width;
    let north_b = cos_a * sin_b * cos_width - sin_a * cos_b;
    if north_a * north_b >= 0.0 {
        return None;
    }
    // Clairaut's relation: the cosine of the latitude times the sine of the
    // direction is the same everywhere on a great circle.
    let east_a = sin_width * cos_b;
    let lat = north_a.hypot(east_a * sin_a).atan2((east_a * cos_a).abs());
    Some(lat.to_degrees().copysign(north_a))
}

#[cfg(test)]
mod tests {
    use super::*;
    use geo::{Geometry, LineString, MultiPolygon, Point, Polygon};
    use wkb::writer::{write_geometry, WriteOptions};
    use wkb::Endianness;

    fn to_wkb(geometry: impl Into<Geometry>, endianness: Endianness) -> Vec<u8> {
        let mut wkb = Vec::new();
        write_geometry(&mut wkb, &geometry.into(), &WriteOptions { endianness }).unwrap();
        wkb
    }

    fn point(lon: f64, lat: f64) -> Vec<u8> {
        to_wkb(Point::new(lon, lat), Endianness::LittleEndian)
    }

    fn polygon(ring: &[(f64, f64)]) -> Polygon {
        Polygon::new(LineString::from(ring.to_vec()), vec![])
    }

    fn polygon_wkb(ring: &[(f64, f64)]) -> Vec<u8> {
        to_wkb(polygon(ring), Endianness::LittleEndian)
    }

    fn stats(values: &[Vec<u8>]) -> GeospatialStatistics {
        let mut accumulator = GeographyAccumulator::new();
        values.iter().for_each(|wkb| accumulator.update_wkb(wkb));
        *accumulator.finish().unwrap()
    }

    /// Returns `[xmin, xmax, ymin, ymax]`.
    fn bounds(values: &[Vec<u8>]) -> Option<[f64; 4]> {
        let stats = stats(values);
        let bbox = stats.bounding_box()?;
        Some([
            bbox.get_xmin(),
            bbox.get_xmax(),
            bbox.get_ymin(),
            bbox.get_ymax(),
        ])
    }

    #[track_caller]
    fn assert_bounds(values: &[Vec<u8>], expected: [f64; 4]) {
        let actual = bounds(values).unwrap();
        for (actual, expected) in actual.iter().zip(expected) {
            assert!((actual - expected).abs() < 2.0 * MARGIN, "{actual:?}");
        }
    }

    #[test]
    fn test_points() {
        let points = [point(-111.8, 34.9), point(2.3, 48.9)];
        assert_bounds(&points, [-111.8, 2.3, 34.9, 48.9]);
        assert_eq!(stats(&points).geospatial_types(), Some(&vec![1]));
        assert_eq!(bounds(&[point(f64::NAN, 5.0)]), None);
    }

    /// A triangle whose edge along 60 degrees north is 80 degrees wide.
    const WIDE: [(f64, f64); 4] = [(0.0, 40.0), (80.0, 60.0), (0.0, 60.0), (0.0, 40.0)];

    /// The highest latitude of that edge, atan(tan(60) / cos(40)).
    const WIDE_TOP: f64 = 66.141_345;

    #[test]
    fn test_edges_reach_past_their_ends() {
        assert_bounds(&[polygon_wkb(&WIDE)], [0.0, 80.0, 40.0, WIDE_TOP]);
        let south = WIDE.map(|(lon, lat)| (lon, -lat));
        assert_bounds(&[polygon_wkb(&south)], [0.0, 80.0, -WIDE_TOP, -40.0]);
    }

    /// Walks along edges of many lengths and directions.
    #[test]
    fn test_box_holds_every_point_of_an_edge() {
        fn unit((lon, lat): (f64, f64)) -> [f64; 3] {
            let ((sin_lon, cos_lon), (sin_lat, cos_lat)) =
                (lon.to_radians().sin_cos(), lat.to_radians().sin_cos());
            [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat]
        }
        for width in [0.0, 0.009_999, 0.01, 0.04, 1.0, 40.0, 120.0, 170.0] {
            for (lat_a, lat_b) in (-89..90)
                .step_by(7)
                .flat_map(|a| (-89..90).step_by(7).map(move |b| (a as f64, b as f64)))
            {
                let (a, b) = ((-30.0, lat_a), (-30.0 + width, lat_b));
                let [xmin, xmax, ymin, ymax] = bounds(&[polygon_wkb(&[a, b, a])]).unwrap();
                let (from, to) = (unit(a), unit(b));
                let (mut lowest, mut highest) = (f64::MAX, f64::MIN);
                for step in 0..=1000 {
                    let t = step as f64 / 1000.0;
                    let [x, y, z] = [0, 1, 2].map(|i| from[i] * (1.0 - t) + to[i] * t);
                    let lon = y.atan2(x).to_degrees();
                    let lat = z.atan2(x.hypot(y)).to_degrees();
                    assert!((xmin..=xmax).contains(&lon), "{a:?} {b:?} {lon}");
                    assert!((ymin..=ymax).contains(&lat), "{a:?} {b:?} {lat}");
                    lowest = lat.min(lowest);
                    highest = lat.max(highest);
                }
                // The box is not larger than it needs to be.
                assert!(lowest - ymin < 0.01 && ymax - highest < 0.01, "{a:?} {b:?}");
            }
        }
    }

    #[test]
    fn test_multipolygons_in_both_byte_orders() {
        let small = [(-9.0, 1.0), (-8.0, 1.0), (-8.0, 2.0), (-9.0, 1.0)];
        let zone = MultiPolygon::new(vec![polygon(&WIDE), polygon(&small)]);
        for endianness in [Endianness::BigEndian, Endianness::LittleEndian] {
            let values = [to_wkb(zone.clone(), endianness)];
            assert_bounds(&values, [-9.0, 80.0, 1.0, WIDE_TOP]);
            assert_eq!(stats(&values).geospatial_types(), Some(&vec![6]));
        }
    }

    #[test]
    fn test_no_box_at_a_pole_or_across_the_antimeridian() {
        for ring in [
            // Around the pole
            vec![(-120.0, 80.0), (0.0, 80.0), (120.0, 80.0), (-120.0, 80.0)],
            // Over the pole
            vec![(0.0, 70.0), (180.0, 70.0), (90.0, 60.0), (0.0, 70.0)],
            // Across the antimeridian
            vec![(170.0, 1.0), (-170.0, 1.0), (-170.0, 2.0), (170.0, 1.0)],
            // A vertex at the pole
            vec![(0.0, -80.0), (10.0, -80.0), (5.0, -90.0), (0.0, -80.0)],
        ] {
            let values = [point(1.0, 1.0), polygon_wkb(&ring), point(2.0, 2.0)];
            assert_eq!(bounds(&values), None, "{ring:?}");
            assert_eq!(stats(&values).geospatial_types(), Some(&vec![1, 3]));
        }
    }

    #[test]
    fn test_box_at_the_antimeridian_holds_every_longitude() {
        // The last one touches 180 only with the margin.
        for lon in [-180.0, 180.0, 180.0 - MARGIN / 2.0] {
            let points = [point(170.0, 1.0), point(lon, 2.0)];
            assert_eq!(bounds(&points).unwrap()[..2], [-180.0, 180.0]);
        }
    }

    #[test]
    fn test_finish_starts_again() {
        let mut accumulator = GeographyAccumulator::new();
        let polygon = polygon_wkb(&[(0.0, 0.0), (1.0, 1.0)]);
        accumulator.update_wkb(&polygon[..polygon.len() - 1]);
        accumulator.update_wkb(&point(1.0, 1.0));
        assert!(!accumulator.is_valid());
        assert!(accumulator.finish().is_none());

        for lon in [10.0, 20.0] {
            accumulator.update_wkb(&point(lon, 5.0));
            let stats = accumulator.finish().unwrap();
            let bbox = stats.bounding_box().unwrap();
            assert_eq!(bbox.get_xmin(), lon - MARGIN);
            assert_eq!(bbox.get_xmax(), lon + MARGIN);
        }
    }
}
