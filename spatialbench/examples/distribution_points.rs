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

//! Prints sample points from each spatial distribution as CSV
//! (`distribution,x,y`), in the unit square.
//!
//! `plot_distributions.py` in this folder runs this example and draws the
//! plots on the data distributions docs page. The docs captions repeat the
//! parameters below, so update them together.

use geo::Geometry;
use spatialbench::spatial::{
    DistributionParams, DistributionType, GeomType, SpatialConfig, SpatialGenerator,
};
use std::sync::OnceLock;

const SEED: u32 = 12345;
const POINTS: u64 = 5_000;
/// The identity affine keeps the points in the unit square.
const UNIT_SQUARE: [f64; 6] = [1.0, 0.0, 0.0, 0.0, 1.0, 0.0];

fn main() {
    let distributions = [
        (
            "uniform",
            DistributionType::Uniform,
            DistributionParams::None,
        ),
        (
            "normal",
            DistributionType::Normal,
            DistributionParams::Normal {
                mu: 0.5,
                sigma: 0.1,
            },
        ),
        (
            "diagonal",
            DistributionType::Diagonal,
            DistributionParams::Diagonal {
                percentage: 0.5,
                buffer: 0.5,
            },
        ),
        (
            "bit",
            DistributionType::Bit,
            DistributionParams::Bit {
                probability: 0.2,
                digits: 10,
            },
        ),
        (
            "sierpinski",
            DistributionType::Sierpinski,
            DistributionParams::None,
        ),
        (
            "thomas",
            DistributionType::Thomas,
            DistributionParams::Thomas {
                parents: 50,
                mean_offspring: 400.0,
                sigma: 0.02,
                pareto_alpha: 1.0,
                pareto_xm: 1.0,
            },
        ),
        (
            "hierarchical-thomas",
            DistributionType::HierarchicalThomas,
            // The trip table's defaults.
            DistributionParams::HierarchicalThomas {
                cities: 60000,
                sub_mean: 15.0,
                sub_sd: 12.0,
                sub_min: 2,
                sub_max: 80,
                sigma_city: 0.006,
                sigma_sub: 0.003,
                pareto_alpha_city: 0.8,
                pareto_xm_city: 1.0,
                pareto_alpha_sub: 1.0,
                pareto_xm_sub: 1.0,
            },
        ),
    ];

    println!("distribution,x,y");
    for (name, dist_type, params) in distributions {
        let config = SpatialConfig {
            dist_type,
            geom_type: GeomType::Point,
            dim: 2,
            seed: SEED,
            width: 0.0,
            height: 0.0,
            maxseg: 0,
            polysize: 0.0,
            params,
        };
        let generator = SpatialGenerator::new(config, OnceLock::new(), OnceLock::new());
        for index in 0..POINTS {
            let Geometry::Point(point) = generator.generate(index, &UNIT_SQUARE) else {
                unreachable!("GeomType::Point always yields a point");
            };
            println!("{name},{},{}", point.x(), point.y());
        }
    }
}
