use super::*;
#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
pub(super) enum Aggregation {
    Avg,
    Sum,
    Min,
    Max,
    Range,
    Count,
    First,
    Last,
    StdP,
    StdS,
    VarP,
    VarS,
    Twa,
    CountNan,
    CountAll,
}
impl Aggregation {
    pub fn name(self) -> &'static str {
        use Aggregation::*;
        match self {
            Avg => "avg",
            Sum => "sum",
            Min => "min",
            Max => "max",
            Range => "range",
            Count => "count",
            First => "first",
            Last => "last",
            StdP => "std.p",
            StdS => "std.s",
            VarP => "var.p",
            VarS => "var.s",
            Twa => "twa",
            CountNan => "countnan",
            CountAll => "countall",
        }
    }
    pub fn parse(v: &[u8]) -> Result<Self> {
        use Aggregation::*;
        [
            Avg, Sum, Min, Max, Range, Count, First, Last, StdP, StdS, VarP, VarS, Twa, CountNan,
            CountAll,
        ]
        .into_iter()
        .find(|x| eq(v, x.name().as_bytes()))
        .ok_or(SYNTAX)
    }
    pub fn calc(self, rows: &[(i64, f64)]) -> Option<f64> {
        use Aggregation::*;
        if self == CountAll {
            return Some(rows.len() as f64);
        }
        if self == CountNan {
            return Some(rows.iter().filter(|(_, v)| v.is_nan()).count() as f64)
                .filter(|n| *n > 0.0);
        }
        let mut count = 0;
        let mut sum = 0.0;
        let mut mean = 0.0;
        let mut m2 = 0.0;
        let mut lo = f64::INFINITY;
        let mut hi = f64::NEG_INFINITY;
        let mut first = 0.0;
        let mut last = 0.0;
        for &(_, v) in rows.iter().filter(|(_, v)| !v.is_nan()) {
            if count == 0 {
                first = v
            }
            last = v;
            count += 1;
            sum += v;
            lo = lo.min(v);
            hi = hi.max(v);
            let diff = v - mean;
            mean += diff / count as f64;
            m2 += diff * (v - mean);
        }
        if count == 0 {
            return None;
        }
        Some(match self {
            Avg | Twa => mean,
            Sum => sum,
            Min => lo,
            Max => hi,
            Range => hi - lo,
            Count => count as f64,
            First => first,
            Last => last,
            StdP => (m2 / count as f64).sqrt(),
            VarP => m2 / count as f64,
            StdS | VarS => {
                let v = if count > 1 {
                    m2 / (count - 1) as f64
                } else {
                    0.0
                };
                if self == StdS { v.sqrt() } else { v }
            }
            CountAll | CountNan => unreachable!(),
        })
    }
    pub fn empty(self, previous: f64) -> f64 {
        match self {
            Self::Sum | Self::Count | Self::CountAll | Self::CountNan => 0.0,
            Self::Last => previous,
            _ => f64::NAN,
        }
    }
}
pub(super) fn bucket(ts: i64, width: i64, align: i64) -> i64 {
    let width = i128::from(width);
    let a = i128::from(align);
    ((i128::from(ts) - a).div_euclid(width) * width + a).clamp(0, i128::from(i64::MAX)) as i64
}
pub(super) fn weighted(
    s: &OrdMap<i64, f64>,
    start: i64,
    stop: i64,
    rows: &[(i64, f64)],
) -> Option<f64> {
    if rows.is_empty() {
        return None;
    }
    let first = s.get_min()?.0;
    let last = s.get_max()?.0;
    let left = start.max(first);
    let right = stop.min(last);
    let interpolate = |t: i64| -> Option<f64> {
        if let Some(&v) = s.get(&t) {
            return Some(v);
        }
        let (&l, &v) = s.range(..t).next_back()?;
        let (&r, &w) = s.range(t..).next()?;
        Some(v + (w - v) * (t - l) as f64 / (r - l) as f64)
    };
    let mut prior = (left, interpolate(left)?);
    if right <= left {
        return Some(prior.1);
    }
    let mut area = 0.0;
    for (t, v) in rows
        .iter()
        .copied()
        .filter(|(t, _)| *t > left && *t < right)
        .chain(std::iter::once((right, interpolate(right)?)))
    {
        area += (prior.1 + v) * 0.5 * (t - prior.0) as f64;
        prior = (t, v);
    }
    Some(area / (right - left) as f64)
}
