use std::cmp::Ordering;

#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::{_pdep_u64, _pext_u64};

use crate::{
    index::DistanceUnit,
    search::{Point, SortOrder},
};

#[inline]
fn encode_morton_64_bit(x: u32) -> u64 {
    let mut x = x as u64;
    x = (x | (x << 32)) & 0x00000000ffffffff;
    x = (x | (x << 16)) & 0x0000FFFF0000FFFF;
    x = (x | (x << 8)) & 0x00FF00FF00FF00FF;
    x = (x | (x << 4)) & 0x0F0F0F0F0F0F0F0F;
    x = (x | (x << 2)) & 0x3333333333333333;
    x = (x | (x << 1)) & 0x5555555555555555;
    x
}

/// interleave two quantized coordinates (x -> even bits, y -> odd bits) into a 64-bit Morton code
#[inline]
fn encode_morton_u32(x_u32: u32, y_u32: u32) -> u64 {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        if is_x86_feature_detected!("bmi2") {
            return unsafe {
                _pdep_u64(x_u32.into(), 0x5555555555555555)
                    | _pdep_u64(y_u32.into(), 0xAAAAAAAAAAAAAAAA)
            };
        }
    }

    (encode_morton_64_bit(y_u32) << 1) | encode_morton_64_bit(x_u32)
}

/// encode 2D-coordinate (lat/lon) into 64-bit Morton code
/// This method is lossy/quantized as two f64 coordinate values are mapped to a single u64 Morton code!
/// The z-value of a point in multidimensions is simply calculated by interleaving the binary representations of its coordinate values.
#[inline]
pub fn encode_morton_2_d(point: &Point) -> u64 {
    encode_morton_u32(quantize(point[0]), quantize(point[1]))
}

/// quantize a coordinate to a two's complement fixed point value with 7 decimal digits (monotone, saturating)
#[inline]
fn quantize(value: f64) -> u32 {
    ((value * 10_000_000.0) as i32) as u32
}

#[inline]
fn decode_morton_64_bit(code: u64) -> u64 {
    let mut x = code & 0x5555555555555555;
    x = (x ^ (x >> 1)) & 0x3333333333333333;
    x = (x ^ (x >> 2)) & 0x0F0F0F0F0F0F0F0F;
    x = (x ^ (x >> 4)) & 0x00FF00FF00FF00FF;
    x = (x ^ (x >> 8)) & 0x0000FFFF0000FFFF;
    x = (x ^ (x >> 16)) & 0x00000000FFFFFFFF;
    x
}

/// decode 64-bit Morton code into 2D-coordinate (lat/lon)
/// This method is lossy/quantized as a single u64 Morton code is converted to two f64 coordinate values!
#[inline]
pub fn decode_morton_2_d(code: u64) -> Point {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        if is_x86_feature_detected!("bmi2") {
            let x_u32 = unsafe { _pext_u64(code, 0x5555555555555555) as u32 };
            let y_u32 = unsafe { _pext_u64(code, 0xAAAAAAAAAAAAAAAA) as u32 };

            return vec![
                (x_u32 as i32) as f64 / 10_000_000.0,
                (y_u32 as i32) as f64 / 10_000_000.0,
            ];
        };
    }

    let x_u32 = decode_morton_64_bit(code) as u32;
    let y_u32 = decode_morton_64_bit(code >> 1) as u32;

    vec![
        (x_u32 as i32) as f64 / 10_000_000.0,
        (y_u32 as i32) as f64 / 10_000_000.0,
    ]
}

#[inline]
fn simplified_distance(point1: &Point, point2: &Point) -> f64 {
    let x = (point2[1] - point1[1]) * f64::cos(DEG2RAD * (point1[0] + point2[0]) / 2.0);
    let y = point2[0] - point1[0];

    x * x + y * y
}

/// Comparison of the distances between two morton encoded positions and a base position
pub fn morton_ordering(
    morton1: u64,
    morton2: u64,
    base_point: &Point,
    order: &SortOrder,
) -> Ordering {
    let point1 = decode_morton_2_d(morton1);
    let point2 = decode_morton_2_d(morton2);

    let distance1 = simplified_distance(&point1, base_point);
    let distance2 = simplified_distance(&point2, base_point);

    if order == &SortOrder::Descending {
        distance1.partial_cmp(&distance2).unwrap_or(Ordering::Equal)
    } else {
        distance2.partial_cmp(&distance1).unwrap_or(Ordering::Equal)
    }
}

const EARTH_RADIUS_KM: f64 = 6371.0087714;
const EARTH_RADIUS_MI: f64 = 3_958.761_315_801_475;
const DEG2RAD: f64 = 0.017_453_292_519_943_295;

/// calculates distance in kilometers or miles between two 2D-coordinates using Euclidian distance (Pythagoras theorem) with Equirectangular approximation.
#[inline]
pub fn euclidian_distance(point1: &Point, point2: &Point, unit: &DistanceUnit) -> f64 {
    let x = DEG2RAD * (point2[1] - point1[1]) * f64::cos(DEG2RAD * (point1[0] + point2[0]) / 2.0);
    let y = DEG2RAD * (point2[0] - point1[0]);

    (if *unit == DistanceUnit::Kilometers {
        EARTH_RADIUS_KM
    } else {
        EARTH_RADIUS_MI
    }) * (x * x + y * y).sqrt()
}

/// Splits a quantized coordinate interval at zero.
/// Coordinates are stored as two's complement, so a negative value has a larger u32 (and thus Morton) value than a non-negative one.
/// Within the negative and within the non-negative half, the order is monotone.
#[inline]
fn split_at_zero(lo: i32, hi: i32) -> ([(i32, i32); 2], usize) {
    let mut parts = [(0, 0); 2];
    let mut n = 0;
    if lo < 0 {
        parts[n] = (lo, hi.min(-1));
        n += 1;
    }
    if hi >= 0 {
        parts[n] = (lo.max(0), hi);
        n += 1;
    }
    (parts, n)
}

/// Converts a Point and a distance radius into up to four (inclusive) ranges of morton_codes for geo search range filtering.
/// The conversion is lossy due to coordinate to Morton code rounding errors and Equirectangular approximation of Euclidian distance.
/// A bounding box crossing the equator and/or the prime meridian is split at zero into sub-boxes,
/// because Morton codes are only monotone within one sign quadrant (min corner <= max corner).
/// A single range min..max would be empty for such boxes. The Morton prefilter is kept for every box.
pub fn point_distance_to_morton_ranges(
    point: &Point,
    distance: f64,
    unit: &DistanceUnit,
) -> Vec<std::ops::RangeInclusive<u64>> {
    let earth_radius = if *unit == DistanceUnit::Kilometers {
        EARTH_RADIUS_KM
    } else {
        EARTH_RADIUS_MI
    };

    let lat_delta = distance / (DEG2RAD * earth_radius);
    // euclidian_distance() scales the longitude difference with cos(mean latitude of both points), not cos(center latitude).
    // The mean latitude of any point inside the radius deviates by at most lat_delta/2 from the center latitude,
    // so using the smallest cosine within that band is a rigorous upper bound for the longitude extent of the search circle.
    // Without it, documents at the east/west edge of large circles at high latitudes fall outside the box (e.g. 500 km at 76°).
    let max_abs_lat = (point[0].abs() + lat_delta / 2.0).min(90.0);
    let cos_lat = f64::cos(DEG2RAD * max_abs_lat);
    let lon_delta = if cos_lat > 1e-12 {
        distance / (DEG2RAD * earth_radius * cos_lat)
    } else {
        f64::INFINITY // at the poles all longitudes are within reach; saturates to the full i32 range
    };

    let (lat_parts, lat_n) = split_at_zero(
        quantize(point[0] - lat_delta) as i32,
        quantize(point[0] + lat_delta) as i32,
    );
    let (lon_parts, lon_n) = split_at_zero(
        quantize(point[1] - lon_delta) as i32,
        quantize(point[1] + lon_delta) as i32,
    );

    let mut ranges = Vec::with_capacity(lat_n * lon_n);
    for &(lat_lo, lat_hi) in &lat_parts[..lat_n] {
        for &(lon_lo, lon_hi) in &lon_parts[..lon_n] {
            ranges.push(
                encode_morton_u32(lat_lo as u32, lon_lo as u32)
                    ..=encode_morton_u32(lat_hi as u32, lon_hi as u32),
            );
        }
    }
    ranges
}

/// Checks if a Morton code falls within any of the given Morton code ranges.
#[inline]
pub fn morton_ranges_contain_morton_code(
    ranges: &[std::ops::RangeInclusive<u64>],
    code: u64,
) -> bool {
    ranges.iter().any(|r| r.contains(&code))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn passes(center: &Point, radius_km: f64, p: &Point) -> bool {
        let ranges = point_distance_to_morton_ranges(center, radius_km, &DistanceUnit::Kilometers);
        let code = encode_morton_2_d(p);
        morton_ranges_contain_morton_code(&ranges, code)
    }

    #[test]
    fn morton_range_boxes_crossing_zero() {
        // (center lat/lon, radius km): London (prime meridian), Singapore (equator), Quito (equator), Washington (no crossing)
        for (center, radius) in [
            (vec![51.5074, -0.1278], 10.0),
            (vec![1.3521, 103.8198], 160.0),
            (vec![-0.18, -78.47], 30.0),
            (vec![38.8951, -77.0364], 10.0),
        ] {
            assert!(passes(&center, radius, &center));
            // points just inside the radius, in all four directions
            let d = radius * 0.95 / 111.19;
            let dlon = d / f64::cos(DEG2RAD * center[0]);
            for p in [
                vec![center[0] + d, center[1]],
                vec![center[0] - d, center[1]],
                vec![center[0], center[1] + dlon],
                vec![center[0], center[1] - dlon],
            ] {
                assert!(euclidian_distance(&center, &p, &DistanceUnit::Kilometers) < radius);
                assert!(passes(&center, radius, &p));
            }
        }

        // large radius at high latitude: document at the east/west edge, previously outside the box (cos(center) vs cos(mean lat))
        assert!(passes(
            &vec![76.42576969404996, 32.68958417983538],
            500.0,
            &vec![76.83464994795173, 13.335793714659276]
        ));

        // the prefilter still rejects far away points
        assert!(!passes(
            &vec![51.5074, -0.1278],
            10.0,
            &vec![-33.8688, 151.2093]
        ));
    }
}
