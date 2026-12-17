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

//! Hilbert curve keys for sorting rows by location.
//!
//! The curve visits every cell of a grid once, and cells that are close on the
//! curve are close in space, so sorting rows by their key keeps nearby rows
//! together.

/// Bits per axis of the grid that [`lonlat_to_hilbert`] uses.
pub const HILBERT_BITS: u32 = 16;

/// Returns the position of a longitude and latitude on a Hilbert curve over the
/// whole world, on a grid of 2^16 by 2^16 cells.
///
/// Coordinates outside the world are clamped to its edge.
pub fn lonlat_to_hilbert(lon: f64, lat: f64) -> u32 {
    let cells = (1u32 << HILBERT_BITS) as f64;
    let x = ((lon + 180.0) / 360.0 * cells).clamp(0.0, cells - 1.0) as u32;
    let y = ((lat + 90.0) / 180.0 * cells).clamp(0.0, cells - 1.0) as u32;
    xy_to_hilbert(HILBERT_BITS, x, y)
}

/// Returns the position of cell (x, y) on a Hilbert curve over a grid of
/// 2^bits by 2^bits cells, using the algorithm on
/// <https://en.wikipedia.org/wiki/Hilbert_curve>.
fn xy_to_hilbert(bits: u32, mut x: u32, mut y: u32) -> u32 {
    let mut d = 0;
    let mut s = 1 << (bits - 1);
    while s > 0 {
        let rx = u32::from(x & s != 0);
        let ry = u32::from(y & s != 0);
        d += s * s * ((3 * rx) ^ ry);
        // Keep the position inside the quadrant, turned so that the curve
        // inside it starts and ends at the same corners as the whole curve.
        x &= s - 1;
        y &= s - 1;
        if ry == 0 {
            if rx == 1 {
                x = s - 1 - x;
                y = s - 1 - y;
            }
            std::mem::swap(&mut x, &mut y);
        }
        s >>= 1;
    }
    d
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_first_order_curve() {
        let order: Vec<u32> = [(0, 0), (0, 1), (1, 1), (1, 0)]
            .into_iter()
            .map(|(x, y)| xy_to_hilbert(1, x, y))
            .collect();
        assert_eq!(order, [0, 1, 2, 3]);
    }

    #[test]
    fn test_curve_visits_every_cell_once_in_steps_of_one_cell() {
        for bits in 1..=5 {
            let side = 1u32 << bits;
            let mut cells = vec![None; (side * side) as usize];
            for x in 0..side {
                for y in 0..side {
                    let d = xy_to_hilbert(bits, x, y) as usize;
                    assert!(cells[d].is_none(), "cell {d} visited twice");
                    cells[d] = Some((x, y));
                }
            }
            let cells: Vec<(u32, u32)> = cells.into_iter().map(Option::unwrap).collect();
            for pair in cells.windows(2) {
                let ((x0, y0), (x1, y1)) = (pair[0], pair[1]);
                assert_eq!(x0.abs_diff(x1) + y0.abs_diff(y1), 1, "{pair:?}");
            }
        }
    }

    #[test]
    fn test_lonlat_corners_and_clamping() {
        let max = u32::MAX;
        // The curve starts in the south west corner and ends in the south east
        // corner.
        assert_eq!(lonlat_to_hilbert(-180.0, -90.0), 0);
        assert_eq!(lonlat_to_hilbert(180.0, -90.0), max);
        assert_eq!(lonlat_to_hilbert(-200.0, -100.0), 0);
        assert_eq!(lonlat_to_hilbert(200.0, -100.0), max);
    }
}
