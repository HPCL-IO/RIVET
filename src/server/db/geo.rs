use super::{ARITY, Db, Op, Reply, Result, SYNTAX, eq, integer, sorted::SortedSet};
use bytes::Bytes;

const LAT: f64 = 85.05112878;
const EARTH: f64 = 6372797.560856;
const SCALE: f64 = (1u64 << 26) as f64;
type Point = (f64, f64);

fn number(raw: &[u8]) -> Result<f64> {
    std::str::from_utf8(raw)
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| v.is_finite())
        .ok_or("ERR invalid float")
}
fn point(lon: &[u8], lat: &[u8]) -> Result<Point> {
    let p = (number(lon)?, number(lat)?);
    if p.0.abs() > 180.0 || p.1.abs() > LAT {
        return Err("ERR invalid longitude,latitude pair");
    }
    Ok(p)
}
fn encode((lon, lat): Point, lat_max: f64) -> u64 {
    let x = ((lon + 180.0) / 360.0 * SCALE) as u64;
    let y = ((lat + lat_max) / (2.0 * lat_max) * SCALE) as u64;
    interleave(x, y)
}
fn interleave(x: u64, y: u64) -> u64 {
    let mut hash = 0;
    for i in 0..27 {
        hash |= ((x >> i) & 1) << (2 * i + 1) | ((y >> i) & 1) << (2 * i);
    }
    hash
}
fn decode(score: f64) -> Point {
    let hash = score as u64;
    let (mut x, mut y) = (0u64, 0u64);
    for i in 0..32 {
        x |= ((hash >> (2 * i + 1)) & 1) << i;
        y |= ((hash >> (2 * i)) & 1) << i;
    }
    (
        ((x as f64 + 0.5) * 360.0 / SCALE - 180.0).min(180.0),
        ((y as f64 + 0.5) * (2.0 * LAT) / SCALE - LAT).min(LAT),
    )
}
fn geohash(p: Point) -> Bytes {
    let bits = encode(p, 90.0);
    let alphabet = b"0123456789bcdefghjkmnpqrstuvwxyz";
    let mut text = [b'0'; 11];
    for (i, ch) in text[..10].iter_mut().enumerate() {
        *ch = alphabet[((bits >> (47 - 5 * i)) & 31) as usize];
    }
    Bytes::copy_from_slice(&text)
}
fn distance(a: Point, b: Point) -> f64 {
    let dlat = ((b.1 - a.1).to_radians() * 0.5).sin();
    let dlon = ((b.0 - a.0).to_radians() * 0.5).sin();
    let hav = dlat * dlat + a.1.to_radians().cos() * b.1.to_radians().cos() * dlon * dlon;
    2.0 * EARTH * hav.clamp(0.0, 1.0).sqrt().asin()
}
fn unit(raw: &[u8]) -> Result<f64> {
    if eq(raw, b"m") {
        Ok(1.0)
    } else if eq(raw, b"km") {
        Ok(1000.0)
    } else if eq(raw, b"ft") {
        Ok(0.3048)
    } else if eq(raw, b"mi") {
        Ok(1609.34)
    } else {
        Err("ERR unsupported unit")
    }
}
fn coords(p: Point) -> Reply {
    Reply::Array(vec![Reply::Double(p.0), Reply::Double(p.1)])
}
fn dist_reply(n: f64) -> Reply {
    Reply::Bulk(format!("{n:.4}").into())
}

enum Shape {
    Radius(f64),
    Box(f64, f64),
}

struct SearchCells {
    prefixes: [u64; 9],
    shift: u32,
}

impl SearchCells {
    fn new((lon, lat): Point, shape: &Shape, unit: f64) -> Self {
        let (w, h, radius) = match *shape {
            Shape::Radius(r) => (r, r, r),
            Shape::Box(w, h) => (w * 0.5, h * 0.5, (w * 0.5).hypot(h * 0.5)),
        };
        let mut radius = radius * unit;
        let mut steps: u32 = 26;
        if radius != 0.0 {
            let mut bits = 1i32;
            while radius < 20_037_726.37 && bits < 30 {
                radius *= 2.0;
                bits += 1;
            }
            steps = (bits - 2 - i32::from(lat.abs() > 66.0) - i32::from(lat.abs() > 80.0))
                .clamp(1, 26) as u32;
        }
        let grid = |bits: u32| {
            let side = 1i64 << bits;
            let x = ((lon + 180.0) * side as f64 / 360.0) as i64;
            let y = ((lat + LAT) * side as f64 / (2.0 * LAT)) as i64;
            (side, x, y)
        };
        let (side, x, y) = grid(steps);
        if steps > 1 {
            let dy = (h * unit / EARTH).to_degrees();
            let dx = (w * unit / EARTH / (lat.abs() + dy).to_radians().cos()).to_degrees();
            let edge = |v: i64, span: f64| v as f64 * span / side as f64 - span * 0.5;
            if edge((y + 1).rem_euclid(side) + 1, 2.0 * LAT) < lat + dy
                || edge((y - 1).rem_euclid(side), 2.0 * LAT) > lat - dy
                || edge((x + 1).rem_euclid(side) + 1, 360.0) < lon + dx
                || edge((x - 1).rem_euclid(side), 360.0) > lon - dx
            {
                steps -= 1;
            }
        }
        let (side, x, y) = grid(steps);
        let moves = [
            (0, 0),
            (0, 1),
            (0, -1),
            (1, 0),
            (-1, 0),
            (1, 1),
            (-1, 1),
            (1, -1),
            (-1, -1),
        ];
        let prefixes = moves.map(|(dx, dy)| {
            let cell = |v: i64, d: i64| if d == 0 { v } else { (v + d).rem_euclid(side) };
            interleave(cell(x, dx) as u64, cell(y, dy) as u64)
        });
        Self {
            prefixes,
            shift: 52 - 2 * steps,
        }
    }

    fn rank(&self, score: f64) -> usize {
        let prefix = score as u64 >> self.shift;
        self.prefixes.iter().position(|p| *p == prefix).unwrap_or(9)
    }
}

enum Origin<'a> {
    Coords(Point),
    Member(&'a Bytes),
}
struct Query<'a> {
    origin: Option<Origin<'a>>,
    shape: Option<Shape>,
    unit: f64,
    sort: Option<bool>,
    count: Option<usize>,
    any: bool,
    dist: bool,
    hash: bool,
    coord: bool,
    store: Option<&'a Bytes>,
    storedist: bool,
}
impl<'a> Query<'a> {
    fn parse(op: Op, a: &'a [Bytes]) -> Result<Self> {
        use Op::*;
        let store = (op == Geosearchstore).then(|| &a[0]);
        let mut q = Self {
            origin: None,
            shape: None,
            unit: 1.0,
            sort: None,
            count: None,
            any: false,
            dist: false,
            hash: false,
            coord: false,
            store,
            storedist: false,
        };
        let modern = matches!(op, Geosearch | Geosearchstore);
        let mut it = a[1 + usize::from(store.is_some())..].iter();
        let mut next = || it.next().ok_or(SYNTAX);
        if !modern {
            q.origin = Some(if matches!(op, Georadius | GeoradiusRo) {
                Origin::Coords(point(next()?, next()?)?)
            } else {
                Origin::Member(next()?)
            });
            q.shape = Some(Shape::Radius(number(next()?)?));
            q.unit = unit(next()?)?;
        }
        while let Ok(o) = next() {
            if eq(o, b"FROMMEMBER") && modern && q.origin.is_none() {
                q.origin = Some(Origin::Member(next()?));
            } else if eq(o, b"FROMLONLAT") && modern && q.origin.is_none() {
                q.origin = Some(Origin::Coords(point(next()?, next()?)?));
            } else if eq(o, b"BYRADIUS") && modern && q.shape.is_none() {
                q.shape = Some(Shape::Radius(number(next()?)?));
                q.unit = unit(next()?)?;
            } else if eq(o, b"BYBOX") && modern && q.shape.is_none() {
                q.shape = Some(Shape::Box(number(next()?)?, number(next()?)?));
                q.unit = unit(next()?)?;
            } else if eq(o, b"COUNT") {
                q.count = Some(
                    usize::try_from(integer(next()?)?)
                        .ok()
                        .filter(|v| *v > 0)
                        .ok_or("ERR COUNT must be positive")?,
                );
            } else if eq(o, b"ANY") {
                q.any = true;
            } else if eq(o, b"ASC") || eq(o, b"DESC") {
                q.sort = Some(eq(o, b"ASC"));
            } else if eq(o, b"WITHCOORD") {
                q.coord = true;
            } else if eq(o, b"WITHHASH") {
                q.hash = true;
            } else if eq(o, b"WITHDIST") {
                q.dist = true;
            } else if eq(o, b"STOREDIST") && op == Geosearchstore {
                q.storedist = true;
            } else if (eq(o, b"STORE") || eq(o, b"STOREDIST"))
                && matches!(op, Georadius | Georadiusbymember)
            {
                q.store = Some(next()?);
                q.storedist = eq(o, b"STOREDIST");
            } else {
                return Err(SYNTAX);
            }
        }
        if q.origin.is_none() {
            return Err("ERR exactly one of FROMMEMBER or FROMLONLAT is required");
        }
        if q.shape.is_none() {
            return Err("ERR exactly one of BYRADIUS and BYBOX is required");
        }
        if q.any && q.count.is_none() {
            return Err("ERR ANY requires COUNT");
        }
        if q.store.is_some() && (q.coord || q.dist || q.hash) {
            return Err(SYNTAX);
        }
        if matches!(q.shape,Some(Shape::Radius(v)) if v<0.0)
            || matches!(q.shape,Some(Shape::Box(w,h)) if w<0.0 || h<0.0)
        {
            return Err("ERR radius, width and height must be non-negative");
        }
        Ok(q)
    }
}
impl Db {
    pub(super) fn geo(&mut self, op: Op, a: &[Bytes], now: i64) -> Result<Reply> {
        use Op::*;
        if !super::super::arity(op, a.len()) {
            return Err(ARITY);
        }
        let key = &a[usize::from(op == Geosearchstore)];
        self.expire_key(key, now);
        if op == Geoadd {
            let mut args = vec![key.clone()];
            let mut i = 1;
            while i < a.len()
                && [b"NX".as_slice(), b"XX", b"CH"]
                    .iter()
                    .any(|o| eq(&a[i], o))
            {
                args.push(a[i].clone());
                i += 1;
            }
            let triples = a[i..].chunks_exact(3);
            if triples.len() == 0
                || !triples.remainder().is_empty()
                || a[1..i].iter().any(|o| eq(o, b"NX")) && a[1..i].iter().any(|o| eq(o, b"XX"))
            {
                return Err(SYNTAX);
            }
            for row in triples {
                args.push(encode(point(&row[0], &row[1])?, LAT).to_string().into());
                args.push(row[2].clone());
            }
            return self.sorted_command(Zadd, &args, now);
        }
        let set = self.sorted(key)?;
        let lookup = |m: &Bytes| set.scores.get(m).copied().map(decode);
        if matches!(op, Geopos | Geohash) {
            return Ok(Reply::Array(
                a[1..]
                    .iter()
                    .map(|m| {
                        lookup(m)
                            .map(|p| {
                                if op == Geopos {
                                    coords(p)
                                } else {
                                    Reply::Bulk(geohash(p))
                                }
                            })
                            .unwrap_or(if op == Geopos {
                                Reply::NullArray
                            } else {
                                Reply::Null
                            })
                    })
                    .collect(),
            ));
        }
        if op == Geodist {
            let scale = a.get(3).map(|v| unit(v)).transpose()?.unwrap_or(1.0);
            return Ok(lookup(&a[1])
                .zip(lookup(&a[2]))
                .map(|(a, b)| dist_reply(distance(a, b) / scale))
                .unwrap_or(Reply::Null));
        }
        let q = Query::parse(op, a)?;
        let center = match q.origin.unwrap() {
            Origin::Coords(p) => Some(p),
            Origin::Member(m) => lookup(m),
        };
        let mut found = Vec::new();
        let shape = q.shape.unwrap();
        if let Some(center) = center {
            let natural = q.any || (q.sort.is_none() && q.count.is_none());
            let cells = natural.then(|| SearchCells::new(center, &shape, q.unit));
            let mut buckets: [Vec<_>; 10] = std::array::from_fn(|_| Vec::new());
            for (member, hash) in &set.order {
                let p = decode(*hash);
                let d = distance(center, p) / q.unit;
                let inside = match shape {
                    Shape::Radius(r) => d <= r,
                    Shape::Box(w, h) => {
                        (center.1 - p.1).to_radians().abs() * EARTH <= h * q.unit / 2.0
                            && distance((center.0, p.1), p) <= w * q.unit / 2.0
                    }
                };
                if inside {
                    if let Some(cells) = &cells {
                        let rank = cells.rank(*hash);
                        if !q.any || q.count != Some(buckets[rank].len()) {
                            buckets[rank].push((member.clone(), *hash, d, p));
                        }
                        if q.any && q.count == Some(buckets[0].len()) {
                            break;
                        }
                    } else {
                        found.push((member.clone(), *hash, d, p));
                    }
                }
            }
            if natural {
                let limit = if q.any {
                    q.count.unwrap_or(usize::MAX)
                } else {
                    usize::MAX
                };
                found = buckets.into_iter().flatten().take(limit).collect();
            }
        } else if !set.order.is_empty() {
            return Err("ERR could not decode requested zset member");
        }
        if let Some(asc) = q
            .sort
            .or_else(|| (q.count.is_some() && !q.any).then_some(true))
        {
            found.sort_by(|a, b| {
                if asc {
                    a.2.total_cmp(&b.2)
                } else {
                    b.2.total_cmp(&a.2)
                }
            });
        }
        found.truncate(q.count.unwrap_or(usize::MAX));
        if let Some(dst) = q.store {
            self.expire_key(dst, now);
            let len = found.len();
            let mut result = SortedSet::default();
            for (m, h, d, _) in found {
                result.put(m, if q.storedist { d } else { h });
            }
            self.store_sorted(dst, result, true);
            return Ok(Reply::Int(len as i64));
        }
        Ok(Reply::Array(
            found
                .into_iter()
                .map(|(m, h, d, p)| {
                    if !(q.dist || q.hash || q.coord) {
                        return Reply::Bulk(m);
                    }
                    let mut row = vec![Reply::Bulk(m)];
                    if q.dist {
                        row.push(dist_reply(d));
                    }
                    if q.hash {
                        row.push(Reply::Int(h as i64));
                    }
                    if q.coord {
                        row.push(coords(p));
                    }
                    Reply::Array(row)
                })
                .collect(),
        ))
    }
}

#[cfg(test)]
mod search_cell_tests {
    use super::*;

    #[test]
    fn visit_origin_cell_first_in_both_hemispheres() {
        for sign in [-1.0, 1.0] {
            let origin = (45.0, sign * 65.0);
            let opposite = (-135.0, sign * 85.05);
            let radius = 5_009_431.0;
            assert!(distance(origin, opposite) < radius);
            let cells = SearchCells::new(origin, &Shape::Radius(radius), 1.0);
            assert_eq!(cells.rank(encode(origin, LAT) as f64), 0);
            assert_eq!(cells.rank(encode(opposite, LAT) as f64), 3);
        }
    }
}
