//! A route's geometry: Google's encoded polyline, where a point lies along
//! it, and the driving time at a distance. `std` only. Points are
//! `(latitude, longitude)` in degrees; lengths are metres and times seconds.

use std::cell::OnceCell;

/// The Earth's mean radius.
const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// Units per degree in an encoded polyline of precision 5.
const PRECISION: f64 = 1e5;

/// The most 5-bit groups one encoded value runs to: a difference of two
/// longitudes, zigzag-coded, is under 2^27.
const VALUE_GROUPS_MAX: u32 = 6;

/// Two passes of a line whose distances from a point differ by less than this
/// are equally near it. It is far below the metre an encoded polyline resolves
/// and far above rounding error.
const TIE_M: f64 = 0.01;

/// The points [`weigh`] works through at a time, and the segments a [`Line`]
/// bounds together. `weigh` compares each point with at most log2 of this many
/// chords, whatever the line's shape, and [`Line::project`] searches only the
/// blocks that can hold the nearest segment, which keeps the work inside an
/// activation's fuel.
const BLOCK_POINTS: usize = 64;

/// The most knots a [`Clock`] holds.
pub const CLOCK_KNOTS_MAX: usize = 256;

/// A string that is no encoded polyline, or a line with no length to place
/// anything along.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed;

/// The points of an encoded polyline of precision 5: two or more, each a
/// valid latitude and longitude.
pub fn decode(encoded: &str) -> Result<Vec<(f64, f64)>, Malformed> {
    let mut bytes = encoded.bytes();
    // A point encodes to two bytes at least.
    let mut points = Vec::with_capacity(encoded.len() / 2);
    let (mut lat, mut lng) = (0i64, 0i64);
    while let Some(first) = bytes.next() {
        lat += decode_value(first, &mut bytes)?;
        let first = bytes.next().ok_or(Malformed)?;
        lng += decode_value(first, &mut bytes)?;
        let point = (lat as f64 / PRECISION, lng as f64 / PRECISION);
        if point.0.abs() > 90.0 || point.1.abs() > 180.0 {
            return Err(Malformed);
        }
        points.push(point);
    }
    if points.len() < 2 {
        return Err(Malformed);
    }
    Ok(points)
}

/// The signed value whose first byte is `first`, the rest read from `bytes`.
fn decode_value(first: u8, bytes: &mut impl Iterator<Item = u8>) -> Result<i64, Malformed> {
    let mut byte = first;
    let mut zigzag = 0i64;
    for group in 0..VALUE_GROUPS_MAX {
        if !(63..=126).contains(&byte) {
            return Err(Malformed);
        }
        let bits = i64::from(byte - 63);
        zigzag |= (bits & 0x1f) << (5 * group);
        if bits & 0x20 == 0 {
            return Ok((zigzag >> 1) ^ -(zigzag & 1));
        }
        byte = bytes.next().ok_or(Malformed)?;
    }
    Err(Malformed)
}

/// `points` as an encoded polyline of precision 5.
pub fn encode(points: &[(f64, f64)]) -> String {
    let mut out = String::new();
    let (mut last_lat, mut last_lng) = (0i64, 0i64);
    for (lat, lng) in points {
        let lat = (lat * PRECISION).round() as i64;
        let lng = (lng * PRECISION).round() as i64;
        encode_value(&mut out, lat - last_lat);
        encode_value(&mut out, lng - last_lng);
        (last_lat, last_lng) = (lat, lng);
    }
    out
}

fn encode_value(out: &mut String, value: i64) {
    let mut zigzag = (value << 1) ^ (value >> 63);
    loop {
        let bits = (zigzag & 0x1f) as u8;
        zigzag >>= 5;
        let more = if zigzag == 0 { 0 } else { 0x20 };
        out.push(char::from(63 + (bits | more)));
        if zigzag == 0 {
            return;
        }
    }
}

/// Below this many radians, 6 km of the globe, [`sine`], [`arcsine`] and
/// [`Latitude::cos`] take the first terms of the series, which are exact to
/// one part in 10^13. The functions themselves cost too much of an
/// activation's fuel at every point of a long line.
const SMALL: f64 = 1e-3;

fn sine(x: f64) -> f64 {
    if x.abs() < SMALL {
        x - x * x * x / 6.0
    } else {
        x.sin()
    }
}

fn arcsine(x: f64) -> f64 {
    if x.abs() < SMALL {
        x + x * x * x / 6.0
    } else {
        x.asin()
    }
}

/// A latitude in radians whose sine and cosine are known, from which a near
/// one's cosine follows.
struct Latitude {
    at: f64,
    sin: f64,
    cos: f64,
}

impl Latitude {
    fn of(degrees: f64) -> Latitude {
        let at = degrees.to_radians();
        let (sin, cos) = at.sin_cos();
        Latitude { at, sin, cos }
    }

    /// The cosine of `degrees`. This becomes that latitude when it is far.
    fn cos(&mut self, degrees: f64) -> f64 {
        let by = degrees.to_radians() - self.at;
        if by.abs() >= SMALL {
            *self = Latitude::of(degrees);
            return self.cos;
        }
        self.cos * (1.0 - by * by / 2.0) - self.sin * sine(by)
    }
}

/// The great-circle distance between two points.
fn haversine(a: (f64, f64), b: (f64, f64)) -> f64 {
    haversine_at(a, b, a.0.to_radians().cos() * b.0.to_radians().cos())
}

/// [`haversine`], given the product of the cosines of the two latitudes.
fn haversine_at(a: (f64, f64), b: (f64, f64), cosines: f64) -> f64 {
    let half_lat = sine((b.0 - a.0).to_radians() / 2.0);
    let half_lng = sine((b.1 - a.1).to_radians() / 2.0);
    let h = half_lat * half_lat + cosines * half_lng * half_lng;
    2.0 * EARTH_RADIUS_M * arcsine(h.sqrt().min(1.0))
}

/// A longitude difference taken the short way round.
fn short_way(degrees: f64) -> f64 {
    if degrees > 180.0 {
        degrees - 360.0
    } else if degrees < -180.0 {
        degrees + 360.0
    } else {
        degrees
    }
}

/// The point `fraction` of the way from `a` to `b`.
fn between(a: (f64, f64), b: (f64, f64), fraction: f64) -> (f64, f64) {
    (
        a.0 + (b.0 - a.0) * fraction,
        short_way(a.1 + short_way(b.1 - a.1) * fraction),
    )
}

/// Metres per degree of latitude, and of longitude at `lat`.
fn metres_per_degree(lat: f64) -> (f64, f64) {
    let north = EARTH_RADIUS_M.to_radians();
    (north, north * lat.to_radians().cos())
}

/// The offset of `b` from `a` in metres east and north, where a degree north
/// and a degree east are `scale` metres.
fn offset(a: (f64, f64), b: (f64, f64), scale: (f64, f64)) -> (f64, f64) {
    (short_way(b.1 - a.1) * scale.1, (b.0 - a.0) * scale.0)
}

/// The point nearest the origin of the segment that starts at `start` and runs
/// by `run`, in metres on a plane: as a fraction of the way along, and the
/// square of its distance from the origin.
fn nearest(start: (f64, f64), run: (f64, f64)) -> (f64, f64) {
    let square = run.0 * run.0 + run.1 * run.1;
    let ahead = -(start.0 * run.0 + start.1 * run.1);
    let fraction = if ahead <= 0.0 {
        0.0
    } else if ahead >= square {
        1.0
    } else {
        ahead / square
    };
    let (x, y) = (start.0 + run.0 * fraction, start.1 + run.1 * fraction);
    (fraction, x * x + y * y)
}

/// The square of the distance from the segment between `start` and `end` of
/// the one of `points` farthest from it, in metres on a plane. Fuel bounds
/// it on a long line, so it does per point only what the square alone needs.
fn farthest(points: &[(f64, f64)], start: (f64, f64), end: (f64, f64)) -> f64 {
    let run = (end.0 - start.0, end.1 - start.1);
    let square = run.0 * run.0 + run.1 * run.1;
    let mut farthest = 0.0;
    for point in points {
        let (x, y) = (point.0 - start.0, point.1 - start.1);
        let ahead = x * run.0 + y * run.1;
        let away = if ahead <= 0.0 {
            x * x + y * y
        } else if ahead >= square {
            let (x, y) = (point.0 - end.0, point.1 - end.1);
            x * x + y * y
        } else {
            let across = x * run.1 - y * run.0;
            across * across / square
        };
        if away > farthest {
            farthest = away;
        }
    }
    farthest
}

/// What each of `points` is worth to the line's shape: the tolerance in metres
/// up to which [`simplify`] keeps it. The line's ends and every
/// [`BLOCK_POINTS`]th point are always kept. A point worth no more than
/// `finest_m` is given no worth.
pub fn weigh(points: &[(f64, f64)], finest_m: f64) -> Vec<f64> {
    let mut weights = vec![0.0; points.len()];
    let Some(last) = points.len().checked_sub(1) else {
        return weights;
    };
    weights[last] = f64::INFINITY;
    let mut plane = Vec::with_capacity(BLOCK_POINTS + 1);
    let mut spans = Vec::new();
    for base in (0..last).step_by(BLOCK_POINTS) {
        weights[base] = f64::INFINITY;
        let block = &points[base..=(base + BLOCK_POINTS).min(last)];
        let scale = metres_per_degree(block[0].0);
        plane.clear();
        plane.extend(block.iter().map(|point| offset(block[0], *point, scale)));
        spans.push((0, block.len() - 1, f64::INFINITY));
        // `within` is the worth of the point the span was split at: a point is
        // kept only where that one is.
        while let Some((from, to, within)) = spans.pop() {
            let (start, end) = (plane[from], plane[to]);
            let farthest = farthest(&plane[from + 1..to], start, end);
            if farthest > finest_m * finest_m {
                let worth = farthest.sqrt().min(within);
                // Splitting at the farthest point, as Douglas–Peucker does,
                // keeps fewer points but takes quadratic time on a jagged line.
                let middle = from.midpoint(to);
                weights[base + middle] = worth;
                spans.push((from, middle, worth));
                spans.push((middle, to, worth));
            }
        }
    }
    weights
}

/// The `points` worth more than `tolerance_m` by the `weights` [`weigh`] gives
/// them: no point dropped lies farther than that from the line that is left.
/// `tolerance_m` is no less than the `finest_m` they were weighed to.
pub fn simplify(points: &[(f64, f64)], weights: &[f64], tolerance_m: f64) -> Vec<(f64, f64)> {
    points
        .iter()
        .zip(weights)
        .filter_map(|(point, weight)| (*weight > tolerance_m).then_some(*point))
        .collect()
}

/// The latitudes and longitudes a block of a line's points spans.
#[derive(Clone, Copy, Debug)]
struct Bounds {
    south: f64,
    north: f64,
    west: f64,
    east: f64,
}

impl Bounds {
    fn of(points: &[(f64, f64)]) -> Bounds {
        points.iter().fold(
            Bounds {
                south: f64::INFINITY,
                north: f64::NEG_INFINITY,
                west: f64::INFINITY,
                east: f64::NEG_INFINITY,
            },
            |bounds, (lat, lng)| Bounds {
                south: bounds.south.min(*lat),
                north: bounds.north.max(*lat),
                west: bounds.west.min(*lng),
                east: bounds.east.max(*lng),
            },
        )
    }

    /// The square of a distance from `place`, on the plane where a degree
    /// north and a degree east are `scale` meters, that no segment between
    /// the points within comes nearer than.
    fn below(&self, place: (f64, f64), scale: (f64, f64)) -> f64 {
        let north = ((self.south - place.0).max(place.0 - self.north) * scale.0 - TIE_M).max(0.0);
        let width = self.east - self.west;
        let (west, east) = (
            short_way(self.west - place.1),
            short_way(self.east - place.1),
        );
        // Where the points span half the globe or the place's opposite
        // meridian, their offsets east wrap, and bound nothing.
        let across = if width < 180.0 && ((east - west) - width).abs() < 1e-9 {
            (west.max(-east) * scale.1 - TIE_M).max(0.0)
        } else {
            0.0
        };
        north * north + across * across
    }
}

/// A route's line, with positions along it stated in the route's own distance:
/// an overview line cuts corners, so it is a little shorter than the route it
/// draws.
#[derive(Clone, Debug)]
pub struct Line {
    points: Vec<(f64, f64)>,
    /// The line's own length from its start to each point.
    lengths: Vec<f64>,
    /// What each run of [`BLOCK_POINTS`] segments spans, in order.
    blocks: OnceCell<Vec<Bounds>>,
    /// The route's length.
    route_m: f64,
}

impl Line {
    /// The line through `points` of a route `route_m` long. A line or a route
    /// of no length is refused.
    pub fn new(points: Vec<(f64, f64)>, route_m: f64) -> Result<Line, Malformed> {
        let (Some(mut last), true) = (points.first().copied(), route_m > 0.0) else {
            return Err(Malformed);
        };
        let mut lengths = Vec::with_capacity(points.len());
        let mut length = 0.0;
        let mut latitude = Latitude::of(last.0);
        let mut last_cos = latitude.cos;
        for point in &points {
            let cos = latitude.cos(point.0);
            length += haversine_at(last, *point, last_cos * cos);
            lengths.push(length);
            (last, last_cos) = (*point, cos);
        }
        if length > 0.0 {
            Ok(Line {
                points,
                lengths,
                blocks: OnceCell::new(),
                route_m,
            })
        } else {
            Err(Malformed)
        }
    }

    fn blocks(&self) -> &[Bounds] {
        self.blocks.get_or_init(|| {
            let last = self.points.len() - 1;
            (0..last)
                .step_by(BLOCK_POINTS)
                .map(|base| Bounds::of(&self.points[base..=(base + BLOCK_POINTS).min(last)]))
                .collect()
        })
    }

    /// The line's own length.
    fn length(&self) -> f64 {
        self.lengths[self.lengths.len() - 1]
    }

    /// The line's own length at `route_m` along the route, within the line.
    fn own_length(&self, route_m: f64) -> f64 {
        (route_m / self.route_m * self.length()).clamp(0.0, self.length())
    }

    /// The point at `length` of the line's own length from its start.
    fn point_at(&self, length: f64) -> (f64, f64) {
        let next = self.lengths.partition_point(|at| *at < length);
        if next == 0 {
            return self.points[0];
        }
        let (from, to) = (self.lengths[next - 1], self.lengths[next]);
        if to == length {
            return self.points[next];
        }
        between(
            self.points[next - 1],
            self.points[next],
            (length - from) / (to - from),
        )
    }

    /// The point at `route_m` along the route. A distance outside the route is
    /// taken at its end.
    pub fn point(&self, route_m: f64) -> (f64, f64) {
        self.point_at(self.own_length(route_m))
    }

    /// The line between two route distances from the origin, each end
    /// interpolated and every point between kept. Distances outside the
    /// route are taken at its ends.
    pub fn slice(&self, from_m: f64, to_m: f64) -> Vec<(f64, f64)> {
        let (from, to) = (self.own_length(from_m), self.own_length(to_m));
        let first = self.lengths.partition_point(|at| *at <= from);
        let last = self.lengths.partition_point(|at| *at < to).max(first);
        let mut out = Vec::with_capacity(last - first + 2);
        out.push(self.point(from_m));
        out.extend_from_slice(&self.points[first..last]);
        out.push(self.point(to_m));
        out
    }

    /// Where `place` lies: the route distance from the origin to the point of
    /// the line nearest it, and the straight-line distance from that point.
    /// Where the line passes equally near twice, the earlier pass is taken.
    pub fn project(&self, place: (f64, f64)) -> (f64, f64) {
        let scale = metres_per_degree(place.0);
        let below: Vec<f64> = self
            .blocks()
            .iter()
            .map(|bounds| bounds.below(place, scale))
            .collect();
        // The nearest any segment comes, nearest blocks first, so a block
        // that cannot come nearer than one already searched is passed over.
        let mut order: Vec<usize> = (0..below.len()).collect();
        order.sort_by(|a, b| below[*a].total_cmp(&below[*b]));
        let mut best = f64::INFINITY;
        for block in order {
            if below[block] >= best {
                break;
            }
            self.segments(block, place, scale, |_, _, square| {
                best = best.min(square);
                false
            });
        }
        // The earliest segment as near as that, to within a centimetre.
        let within = (best.sqrt() + TIE_M).powi(2);
        let mut nearest = None;
        for (block, below) in below.iter().enumerate() {
            if *below <= within {
                self.segments(block, place, scale, |segment, along, square| {
                    let near = square <= within;
                    if near {
                        nearest = Some((segment, along));
                    }
                    near
                });
            }
            if nearest.is_some() {
                break;
            }
        }
        let (index, fraction) = nearest.expect("the nearest segment is as near as itself");
        let (from, to) = (self.lengths[index], self.lengths[index + 1]);
        let along = (from + (to - from) * fraction) / self.length() * self.route_m;
        let foot = between(self.points[index], self.points[index + 1], fraction);
        (along.min(self.route_m), haversine(place, foot))
    }

    /// Each segment of `block` in order, until `visit` returns true: the
    /// index of its first point, the fraction of the way along it nearest
    /// `place`, and the square of the distance from there, on the plane where
    /// a degree north and a degree east are `scale` meters.
    fn segments(
        &self,
        block: usize,
        place: (f64, f64),
        scale: (f64, f64),
        mut visit: impl FnMut(usize, f64, f64) -> bool,
    ) {
        let half_turn = 180.0 * scale.1;
        let base = block * BLOCK_POINTS;
        let last = (base + BLOCK_POINTS).min(self.points.len() - 1);
        let mut start = offset(place, self.points[base], scale);
        for segment in base..last {
            let end = offset(place, self.points[segment + 1], scale);
            let mut east = end.0 - start.0;
            // Opposite the place, the offsets jump from one side to the other.
            if east.abs() > half_turn {
                east -= (2.0 * half_turn).copysign(east);
            }
            let (along, square) = nearest(start, (east, end.1 - start.1));
            if visit(segment, along, square) {
                return;
            }
            start = end;
        }
    }
}

/// The travel time at each distance along a route, interpolated between the
/// ends of its steps.
#[derive(Clone, Debug, PartialEq)]
pub struct Clock {
    /// `(metres, seconds)` from the origin, neither ever decreasing, from
    /// `(0, 0)` to the route's totals.
    knots: Vec<(f64, f64)>,
}

impl Clock {
    /// The clock of a route of `total` metres and seconds whose steps take
    /// `steps` metres and seconds each, in order. The steps are scaled to end
    /// at `total`; steps that add up to no distance or no time say nothing,
    /// and the pace is then even.
    pub fn new(steps: &[(f64, f64)], total: (f64, f64)) -> Clock {
        let mut knots = vec![(0.0, 0.0)];
        let mut sum = (0.0, 0.0);
        for step in steps {
            sum = (sum.0 + step.0, sum.1 + step.1);
            knots.push(sum);
        }
        if sum.0 > 0.0 && sum.1 > 0.0 {
            for knot in &mut knots {
                *knot = (knot.0 / sum.0 * total.0, knot.1 / sum.1 * total.1);
            }
            let last = knots.len() - 1;
            knots[last] = total;
        } else {
            knots = vec![(0.0, 0.0), total];
        }
        if knots.len() > CLOCK_KNOTS_MAX {
            let last = knots.len() - 1;
            let every = last.div_ceil(CLOCK_KNOTS_MAX - 2);
            knots = knots
                .into_iter()
                .enumerate()
                .filter_map(|(index, knot)| (index % every == 0 || index == last).then_some(knot))
                .collect();
        }
        Clock { knots }
    }

    /// The clock whose [`Clock::knots`] are `knots`. Fewer than two knots, a
    /// first that is not `(0, 0)`, or any that decrease are refused.
    pub fn from_knots(knots: Vec<(f64, f64)>) -> Result<Clock, Malformed> {
        let ordered = knots
            .windows(2)
            .all(|pair| pair[0].0 <= pair[1].0 && pair[0].1 <= pair[1].1);
        if knots.len() >= 2 && knots[0] == (0.0, 0.0) && ordered {
            Ok(Clock { knots })
        } else {
            Err(Malformed)
        }
    }

    /// `(metres, seconds)` from the origin, in order, from `(0, 0)` to
    /// [`Clock::total`].
    pub fn knots(&self) -> &[(f64, f64)] {
        &self.knots
    }

    /// The route's length and duration.
    pub fn total(&self) -> (f64, f64) {
        self.knots[self.knots.len() - 1]
    }

    /// The travel time from the origin to `metres` along the route.
    pub fn seconds_at(&self, metres: f64) -> f64 {
        if metres >= self.total().0 {
            return self.total().1;
        }
        let next = self.knots.partition_point(|knot| knot.0 < metres);
        if next == 0 {
            return 0.0;
        }
        let (from, to) = (self.knots[next - 1], self.knots[next]);
        from.1 + (to.1 - from.1) * (metres - from.0) / (to.0 - from.0)
    }

    /// The distance along the route at which the travel time from the origin
    /// reaches `seconds`. Where the route takes time without moving, the
    /// first distance that time is reached at.
    pub fn metres_at(&self, seconds: f64) -> f64 {
        if seconds >= self.total().1 {
            return self.total().0;
        }
        let next = self.knots.partition_point(|knot| knot.1 < seconds);
        if next == 0 {
            return 0.0;
        }
        let (from, to) = (self.knots[next - 1], self.knots[next]);
        from.0 + (to.0 - from.0) * (seconds - from.1) / (to.1 - from.1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example of Google's polyline algorithm page.
    const EXAMPLE: &str = "_p~iF~ps|U_ulLnnqC_mqNvxq`@";
    const EXAMPLE_POINTS: [(f64, f64); 3] = [(38.5, -120.2), (40.7, -120.95), (43.252, -126.453)];

    /// The length of one degree of a great circle.
    const DEGREE_M: f64 = 111_195.08;

    fn near(got: f64, want: f64, within: f64) {
        assert!((got - want).abs() <= within, "{got} is not {want}");
    }

    /// A line along the equator with a point every `step` degrees.
    fn equator(points: usize, step: f64) -> Vec<(f64, f64)> {
        (0..points).map(|n| (0.0, n as f64 * step)).collect()
    }

    #[test]
    fn the_codec_reads_and_writes_googles_example() {
        assert_eq!(decode(EXAMPLE), Ok(EXAMPLE_POINTS.to_vec()));
        assert_eq!(encode(&EXAMPLE_POINTS), EXAMPLE);
    }

    #[test]
    fn the_codec_round_trips_a_long_line() {
        // Integer units of 1e-5 degrees, so each coordinate is one the
        // encoding holds exactly; the ends are the widest differences.
        let mut points: Vec<(f64, f64)> = (0..20_000i64)
            .map(|n| {
                (
                    (n * 37 % 18_000_000 - 9_000_000) as f64 / PRECISION,
                    (n * n * 7 % 36_000_000 - 18_000_000) as f64 / PRECISION,
                )
            })
            .collect();
        points.push((90.0, 180.0));
        points.push((-90.0, -180.0));
        let encoded = encode(&points);
        assert_eq!(decode(&encoded), Ok(points));
    }

    #[test]
    fn the_codec_refuses_what_is_no_line() {
        let one_point = encode(&[(38.5, -120.2)]);
        let off_the_globe = encode(&[(0.0, 0.0), (91.0, 0.0)]);
        for malformed in [
            "",
            // A value cut mid-way, and a latitude with no longitude.
            "abc",
            "??_p~iF",
            // Bytes outside the alphabet.
            "?? ?",
            "??\u{e9}?",
            // A value longer than any coordinate.
            "~~~~~~~~?",
            &one_point,
            &off_the_globe,
        ] {
            assert_eq!(decode(malformed), Err(Malformed), "{malformed:?}");
        }
    }

    #[test]
    fn a_line_measures_itself_and_scales_to_the_route() {
        let line = Line::new(equator(3, 1.0), 4.0 * DEGREE_M).unwrap();
        near(line.lengths[1], DEGREE_M, 1.0);
        near(line.length(), 2.0 * DEGREE_M, 1.0);
        // Half way along the line is half way along the route.
        near(line.project((0.0, 1.0)).0, 2.0 * DEGREE_M, 1.0);
        // A degree of longitude at 60 degrees north is half as long.
        let north = Line::new(vec![(60.0, 0.0), (60.0, 1.0)], 1.0).unwrap();
        near(north.length(), DEGREE_M / 2.0, 5.0);
    }

    #[test]
    fn short_segments_measure_as_the_functions_do() {
        // Steps of every size either side of where the series take over, on
        // lines that climb away from the latitude last worked out.
        for step in [1e-5, 1e-3, 0.02, 0.1, 0.11, 0.12, 0.5] {
            for start in [-80.0, 0.0, 47.0] {
                let points: Vec<(f64, f64)> = (0..60)
                    .map(|n| (start + step * f64::from(n), step * f64::from(n * 7 % 5)))
                    .collect();
                let whole: f64 = points
                    .windows(2)
                    .map(|pair| {
                        let [a, b] =
                            [pair[0], pair[1]].map(|at| (at.0.to_radians(), at.1.to_radians()));
                        let h = ((b.0 - a.0) / 2.0).sin().powi(2)
                            + a.0.cos() * b.0.cos() * ((b.1 - a.1) / 2.0).sin().powi(2);
                        2.0 * EARTH_RADIUS_M * h.sqrt().asin()
                    })
                    .sum();
                let line = Line::new(points, 1.0).unwrap();
                // The differences of nearby coordinates carry a few parts in
                // 10^11 of rounding of their own.
                near(line.length() / whole, 1.0, 1e-9);
            }
        }
    }

    #[test]
    fn farthest_is_what_the_nearest_point_of_the_segment_gives() {
        let points: Vec<(f64, f64)> = (0..200)
            .map(|n| {
                (
                    (f64::from(n) * 0.7).sin() * 9.0,
                    (f64::from(n) * 1.3).cos() * 9.0,
                )
            })
            .collect();
        for (start, end) in [
            ((-3.0, -2.0), (4.0, 1.0)),
            ((0.0, 5.0), (0.0, -5.0)),
            ((1.0, 1.0), (1.0, 1.0)),
        ] {
            let run = (end.0 - start.0, end.1 - start.1);
            for point in &points {
                let (_, square) = nearest((start.0 - point.0, start.1 - point.1), run);
                near(farthest(&[*point], start, end), square, 1e-9);
            }
            let most = points
                .iter()
                .map(|point| farthest(&[*point], start, end))
                .fold(0.0, f64::max);
            assert_eq!(farthest(&points, start, end), most);
        }
        assert_eq!(farthest(&[], (0.0, 0.0), (1.0, 0.0)), 0.0);
    }

    #[test]
    fn a_line_with_no_length_is_refused() {
        let still = vec![(1.0, 2.0), (1.0, 2.0)];
        assert_eq!(Line::new(still, 5.0).unwrap_err(), Malformed);
        assert_eq!(Line::new(equator(2, 1.0), 0.0).unwrap_err(), Malformed);
        assert_eq!(Line::new(Vec::new(), 5.0).unwrap_err(), Malformed);
    }

    #[test]
    fn a_place_is_projected_onto_the_line() {
        let line = Line::new(equator(5, 0.1), 0.4 * DEGREE_M).unwrap();
        let cases = [
            ("on the line", (0.0, 0.15), 0.15, 0.0),
            ("beside it", (0.01, 0.25), 0.25, 0.01),
            ("before the start", (0.0, -0.02), 0.0, 0.02),
            ("past the end", (0.0, 0.43), 0.4, 0.03),
        ];
        for (what, place, along, off) in cases {
            let got = line.project(place);
            near(got.0, along * DEGREE_M, 1.0);
            near(got.1, off * DEGREE_M, 1.0);
            assert!(got.0 <= 0.4 * DEGREE_M, "{what}");
        }
    }

    #[test]
    fn a_place_equally_near_two_passes_is_on_the_earlier() {
        let line = Line::new(
            vec![(0.0, 0.0), (0.013, 0.31), (0.0, 0.0)],
            2.0 * 0.31 * DEGREE_M,
        )
        .unwrap();
        for n in 1..30 {
            let (along, _) = line.project((0.02, f64::from(n) / 100.0));
            assert!(along < 0.31 * DEGREE_M, "{n}: {along}");
        }
    }

    #[test]
    fn a_slice_of_the_whole_route_is_the_whole_line() {
        let points = EXAMPLE_POINTS.to_vec();
        let line = Line::new(points.clone(), 1_000_000.0).unwrap();
        assert_eq!(line.slice(0.0, 1_000_000.0), points);
        assert_eq!(line.slice(-5.0, 2_000_000.0), points);
        assert_eq!(encode(&line.slice(0.0, 1_000_000.0)), EXAMPLE);
    }

    #[test]
    fn a_slice_interpolates_both_ends() {
        // Four degrees of the equator, drawn by a route twice as long.
        let line = Line::new(equator(5, 1.0), 8.0 * DEGREE_M).unwrap();
        let slice = line.slice(1.0 * DEGREE_M, 5.0 * DEGREE_M);
        assert_eq!(slice.len(), 4);
        near(slice[0].1, 0.5, 1e-9);
        assert_eq!(&slice[1..3], &[(0.0, 1.0), (0.0, 2.0)]);
        near(slice[3].1, 2.5, 1e-9);
        let inside = line.slice(0.5 * DEGREE_M, 1.0 * DEGREE_M);
        assert_eq!(inside.len(), 2);
        near(inside[0].1, 0.25, 1e-9);
        near(inside[1].1, 0.5, 1e-9);
        let still = line.slice(DEGREE_M * 3.0, DEGREE_M * 3.0);
        assert_eq!(still.len(), 2);
        assert_eq!(still[0], still[1]);
        near(still[0].1, 1.5, 1e-9);
    }

    #[test]
    fn a_point_is_where_a_slice_would_end() {
        let points = EXAMPLE_POINTS.to_vec();
        let line = Line::new(points.clone(), 1_000_000.0).unwrap();
        assert_eq!(line.point(0.0), points[0]);
        assert_eq!(line.point(1_000_000.0), points[2]);
        let slice = line.slice(123_456.0, 654_321.0);
        assert_eq!(line.point(123_456.0), slice[0]);
        assert_eq!(line.point(654_321.0), slice[slice.len() - 1]);
        // A quarter of a route drawn by four degrees of the equator.
        let line = Line::new(equator(5, 1.0), 8.0 * DEGREE_M).unwrap();
        near(line.point(2.0 * DEGREE_M).1, 1.0, 1e-9);
    }

    /// A wandering line of many blocks that doubles back on itself, about
    /// `centre` degrees east.
    fn wandering(centre: f64) -> Vec<(f64, f64)> {
        (0..1_000)
            .map(|n| {
                let n = f64::from(n);
                (
                    (n / 37.0).sin() * 0.3,
                    short_way(centre + (n / 200.0).sin() * 2.0 + n * 0.0005),
                )
            })
            .collect()
    }

    /// Places scattered about `centre` degrees east.
    fn scattered(centre: f64) -> impl Iterator<Item = (f64, f64)> {
        (0..300).map(move |n| {
            let n = f64::from(n);
            (
                (n * 0.7).sin() * 0.5,
                short_way(centre + (n * 1.3).cos() * 2.5),
            )
        })
    }

    #[test]
    fn projecting_by_blocks_finds_what_every_segment_would() {
        every_segment_agrees(&wandering(0.0), scattered(0.0));
    }

    #[test]
    fn projecting_by_blocks_across_the_antimeridian_finds_what_every_segment_would() {
        let points = wandering(180.0);
        // Blocks wholly on each side of it, and across it.
        let line = Line::new(points.clone(), 500_000.0).unwrap();
        let blocks = line.blocks();
        assert!(blocks.iter().any(|block| block.west > 0.0));
        assert!(blocks.iter().any(|block| block.east < 0.0));
        assert!(
            blocks
                .iter()
                .any(|block| block.west < -179.0 && block.east > 179.0)
        );
        let opposite = (0..10).map(|n| (f64::from(n) * 0.1 - 0.5, f64::from(n) * 0.01));
        every_segment_agrees(&points, scattered(180.0).chain(opposite));
    }

    /// `Line::project` on `points` gives each of `places` the position a scan
    /// of every segment does.
    fn every_segment_agrees(points: &[(f64, f64)], places: impl Iterator<Item = (f64, f64)>) {
        let line = Line::new(points.to_vec(), 500_000.0).unwrap();
        for place in places {
            let scale = metres_per_degree(place.0);
            let squares: Vec<(f64, f64)> = points
                .windows(2)
                .map(|ends| {
                    let start = offset(place, ends[0], scale);
                    nearest(start, offset(ends[0], ends[1], scale))
                })
                .collect();
            let best = squares
                .iter()
                .map(|(_, square)| *square)
                .fold(f64::INFINITY, f64::min);
            let within = (best.sqrt() + TIE_M).powi(2);
            let index = squares
                .iter()
                .position(|(_, square)| *square <= within)
                .unwrap();
            let fraction = squares[index].0;
            let length =
                line.lengths[index] + (line.lengths[index + 1] - line.lengths[index]) * fraction;
            let (along, off) = line.project(place);
            near(along, length / line.length() * 500_000.0, 1e-6);
            near(
                off,
                haversine(place, between(points[index], points[index + 1], fraction)),
                1e-6,
            );
        }
    }

    #[test]
    fn a_line_crosses_the_antimeridian() {
        let line = Line::new(vec![(0.0, 179.9), (0.0, -179.9)], 0.2 * DEGREE_M).unwrap();
        near(line.length(), 0.2 * DEGREE_M, 1.0);
        for (lng, along) in [(179.95, 0.05), (-179.95, 0.15)] {
            let got = line.project((0.0, lng));
            near(got.0, along * DEGREE_M, 1.0);
            near(got.1, 0.0, 1.0);
        }
        // The line passes opposite this place, not through it.
        let (_, off) = line.project((0.0, 0.0));
        assert!(off > 179.0 * DEGREE_M, "{off}");
    }

    #[test]
    fn simplify_keeps_the_ends_and_stays_within_tolerance() {
        let points: Vec<(f64, f64)> = (0..2_000)
            .map(|n| {
                let n = f64::from(n);
                (
                    (n / 40.0).sin() * 0.01 + (n * 1.7).sin() * 0.0001,
                    n * 0.001,
                )
            })
            .collect();
        let weights = weigh(&points, 5.0);
        for tolerance in [5.0, 25.0, 400.0] {
            let thin = simplify(&points, &weights, tolerance);
            assert!(thin.len() < points.len(), "{tolerance}");
            assert_eq!(thin[0], points[0]);
            assert_eq!(thin[thin.len() - 1], points[points.len() - 1]);
            for point in &points {
                let off = thin
                    .windows(2)
                    .map(|ends| {
                        let scale = metres_per_degree(point.0);
                        let start = offset(*point, ends[0], scale);
                        nearest(start, offset(ends[0], ends[1], scale)).1.sqrt()
                    })
                    .fold(f64::INFINITY, f64::min);
                assert!(off <= tolerance + 0.01, "{off} over {tolerance}");
            }
        }
    }

    #[test]
    fn simplify_leaves_the_block_ends_of_a_degenerate_line() {
        let simplified = |points: &[(f64, f64)], tolerance| {
            simplify(points, &weigh(points, tolerance), tolerance)
        };
        let straight = equator(1_000, 0.001);
        let mut ends: Vec<_> = straight.iter().copied().step_by(BLOCK_POINTS).collect();
        ends.push(straight[straight.len() - 1]);
        assert_eq!(simplified(&straight, 1.0), ends);
        let still = vec![(1.0, 2.0); 1_000];
        assert_eq!(simplified(&still, 0.0), vec![(1.0, 2.0); ends.len()]);
        assert_eq!(simplified(&still[..2], 1.0), still[..2]);
        assert_eq!(simplified(&still[..1], 1.0), still[..1]);
        assert_eq!(simplified(&[], 1.0), []);
    }

    #[test]
    fn a_clock_ends_exactly_at_the_totals() {
        // 30 km at one pace, then 10 km at a third of it; the totals are
        // traffic's and the route's own, not the steps' sums.
        let clock = Clock::new(&[(30_000.0, 900.0), (10_000.0, 900.0)], (40_004.0, 3_600.0));
        assert_eq!(clock.total(), (40_004.0, 3_600.0));
        assert_eq!(clock.seconds_at(40_004.0), 3_600.0);
        assert_eq!(clock.seconds_at(1e9), 3_600.0);
        assert_eq!(clock.seconds_at(0.0), 0.0);
        near(clock.seconds_at(30_003.0), 1_800.0, 1e-6);
        near(clock.seconds_at(15_001.5), 900.0, 1e-6);
        near(clock.seconds_at(35_003.5), 2_700.0, 1e-6);
    }

    #[test]
    fn a_clock_without_usable_steps_runs_evenly() {
        for steps in [&[][..], &[(0.0, 5.0)][..], &[(5.0, 0.0)][..]] {
            let clock = Clock::new(steps, (1_000.0, 100.0));
            assert_eq!(clock.knots(), [(0.0, 0.0), (1_000.0, 100.0)]);
            near(clock.seconds_at(250.0), 25.0, 1e-9);
        }
    }

    #[test]
    fn a_clock_waits_where_a_step_takes_time_and_no_distance() {
        let clock = Clock::new(&[(100.0, 10.0), (0.0, 30.0), (100.0, 10.0)], (200.0, 50.0));
        near(clock.seconds_at(100.0), 10.0, 1e-9);
        near(clock.seconds_at(150.0), 45.0, 1e-9);
    }

    #[test]
    fn a_clock_of_many_steps_is_thinned() {
        for steps in [CLOCK_KNOTS_MAX - 1, CLOCK_KNOTS_MAX, 1_000, 5_000] {
            let total = (steps as f64 * 100.0, steps as f64 * 7.0);
            let clock = Clock::new(&vec![(100.0, 7.0); steps], total);
            assert!(clock.knots().len() <= CLOCK_KNOTS_MAX, "{steps}");
            assert!(clock.knots().len() > CLOCK_KNOTS_MAX / 3, "{steps}");
            assert_eq!(clock.knots()[0], (0.0, 0.0));
            assert_eq!(clock.total(), total);
            near(clock.seconds_at(total.0 / 3.0), total.1 / 3.0, 1e-6);
        }
    }

    #[test]
    fn a_clock_reads_distance_back_from_time() {
        let clock = Clock::new(
            &[(30_000.0, 900.0), (0.0, 300.0), (10_000.0, 900.0)],
            (40_000.0, 2_100.0),
        );
        for metres in [
            0.0, 1.0, 15_000.0, 29_999.0, 30_000.0, 30_001.0, 39_999.0, 40_000.0,
        ] {
            near(clock.metres_at(clock.seconds_at(metres)), metres, 1e-6);
        }
        // Waiting, the distance stands still: every time in the wait is at
        // the one place it happens.
        for seconds in [900.0, 1_000.0, 1_200.0] {
            near(clock.metres_at(seconds), 30_000.0, 1e-9);
        }
        assert_eq!(clock.metres_at(-1.0), 0.0);
        assert_eq!(clock.metres_at(9_999.0), 40_000.0);
    }

    #[test]
    fn a_clock_is_read_back_from_its_knots() {
        let clock = Clock::new(&[(30.0, 9.0), (10.0, 9.0)], (41.0, 20.0));
        assert_eq!(Clock::from_knots(clock.knots().to_vec()), Ok(clock));
        for knots in [
            vec![],
            vec![(0.0, 0.0)],
            vec![(1.0, 0.0), (2.0, 1.0)],
            vec![(0.0, 0.0), (2.0, 1.0), (1.0, 2.0)],
            vec![(0.0, 0.0), (1.0, 2.0), (2.0, 1.0)],
        ] {
            assert_eq!(
                Clock::from_knots(knots.clone()),
                Err(Malformed),
                "{knots:?}"
            );
        }
    }
}
