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

use crate::spatial::utils::{
    apply_affine, clamp_polygon_to_dateline, crosses_dateline, round_coordinate, round_coordinates,
    wrap_around_longitude,
};
use crate::spatial::{GeomType, SpatialConfig};
use geo::orient::Direction;
use geo::{coord, Geometry, LineString, Orient, Point, Polygon};
use rand::rngs::StdRng;
use rand::Rng;
use std::f64::consts::PI;

pub const GEOMETRY_PRECISION: f64 = 1_000_000_000.0;

pub fn emit_geom(
    center01: (f64, f64),
    geom_type: GeomType,
    config: &SpatialConfig,
    rng: &mut StdRng,
    m: &[f64; 6],
) -> Geometry {
    match geom_type {
        GeomType::Point => generate_point_geom(center01, m),
        GeomType::Box => generate_box_geom(center01, config, rng, m),
        GeomType::Polygon => generate_polygon_geom(center01, config, rng, m),
    }
}

pub fn generate_point_geom(center: (f64, f64), m: &[f64; 6]) -> Geometry {
    let (x, y) = apply_affine(center.0, center.1, m);
    let x = wrap_around_longitude(x);
    let (x, y) = round_coordinates(x, y, GEOMETRY_PRECISION);
    Geometry::Point(Point::new(x, y))
}

pub fn generate_box_geom(
    center: (f64, f64),
    config: &SpatialConfig,
    rng: &mut StdRng,
    m: &[f64; 6],
) -> Geometry {
    let half_width = rng.gen::<f64>() * config.width / 2.0;
    let half_height = rng.gen::<f64>() * config.height / 2.0;

    let corners = [
        (center.0 - half_width, center.1 - half_height),
        (center.0 + half_width, center.1 - half_height),
        (center.0 + half_width, center.1 + half_height),
        (center.0 - half_width, center.1 + half_height),
        (center.0 - half_width, center.1 - half_height),
    ];

    let coords: Vec<_> = corners
        .iter()
        .map(|&(x, y)| apply_affine(x, y, m))
        .map(|(x, y)| round_coordinates(x, y, GEOMETRY_PRECISION))
        .map(|(x, y)| coord! { x: x, y: y })
        .collect();

    let mut polygon = Polygon::new(LineString::from(coords), vec![]);

    // Handle polygons crossing the dateline
    if crosses_dateline(&polygon) {
        polygon = clamp_polygon_to_dateline(&polygon);
    }
    wrap_polygon_past_dateline(&mut polygon);

    polygon = polygon.orient(Direction::Default);
    Geometry::Polygon(polygon)
}

pub fn generate_polygon_geom(
    center: (f64, f64),
    config: &SpatialConfig,
    rng: &mut StdRng,
    m: &[f64; 6],
) -> Geometry {
    let min_segs = 3;
    let num_segments = if config.maxseg <= 3 {
        3
    } else {
        rng.gen_range(0..=(config.maxseg - min_segs)) + min_segs
    };

    let mut angles: Vec<f64> = (0..num_segments)
        .map(|_| rng.gen::<f64>() * 2.0 * PI)
        .collect();
    angles.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let mut ring = angles
        .iter()
        .map(|&ang| {
            let (x0, y0) = (
                center.0 + config.polysize * libm::cos(ang),
                center.1 + config.polysize * libm::sin(ang),
            );
            let (x1, y1) = apply_affine(x0, y0, m);
            let (xr, yr) = round_coordinates(x1, y1, GEOMETRY_PRECISION);
            coord! { x: xr, y: yr }
        })
        .collect::<Vec<_>>();

    if let Some(first) = ring.first().copied() {
        ring.push(first);
    }

    let mut polygon = Polygon::new(LineString::from(ring), vec![]);

    // Handle polygons crossing the dateline
    if crosses_dateline(&polygon) {
        polygon = clamp_polygon_to_dateline(&polygon);
    }
    wrap_polygon_past_dateline(&mut polygon);

    polygon = polygon.orient(Direction::Default);
    Geometry::Polygon(polygon)
}

/// Moves a polygon that lies entirely outside -180 to 180 degrees of longitude back into that
/// range. Other polygons stay as they are.
fn wrap_polygon_past_dateline(polygon: &mut Polygon) {
    if polygon.exterior().coords().all(|c| c.x.abs() > 180.0) {
        polygon.exterior_mut(|ring| {
            for c in ring.coords_mut() {
                c.x = round_coordinate(wrap_around_longitude(c.x), GEOMETRY_PRECISION);
            }
        });
    }
}
