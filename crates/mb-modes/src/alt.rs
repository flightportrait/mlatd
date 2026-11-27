//! Altitude field encoding and decoding: the 25-ft (Q=1) form and the
//! 100-ft Gillham form (Q=0). The synthetic fleet used to fly Q=1 only;
//! real Mode-S-only traffic, the aircraft an MLAT server exists for, is
//! where the older encoders with 100-ft Gillham altitudes are found.

/// AC12: the 12-bit altitude field of DF17 airborne position (TC 9–18).
/// Layout (MSB..LSB): N[10:4], Q=1, N[3:0] where alt_ft = 25·N − 1000.
/// Returns None outside the encodable range.
pub fn ac12(alt_ft: i32) -> Option<u16> {
    // Callers pre-quantize to 25 ft (quantize_25ft); integer division here
    // silently floors any residue, which is fine at MLAT scales.
    let n = (alt_ft + 1000) / 25;
    if !(0..=2047).contains(&n) {
        return None;
    }
    let n = n as u16;
    Some(((n & 0x7F0) << 1) | 0x010 | (n & 0x00F))
}

/// AC13: the 13-bit altitude field of DF0/DF4/DF16/DF20 replies.
/// Layout (MSB..LSB): N[10:5], M=0, N[4], Q=1, N[3:0].
pub fn ac13(alt_ft: i32) -> Option<u16> {
    let n = (alt_ft + 1000) / 25;
    if !(0..=2047).contains(&n) {
        return None;
    }
    let n = n as u16;
    Some(((n & 0x7E0) << 2) | ((n & 0x010) << 1) | 0x010 | (n & 0x00F))
}

/// Quantize a true altitude to the nearest encodable 25-ft step.
pub fn quantize_25ft(alt_ft: f64) -> i32 {
    (((alt_ft + 1000.0) / 25.0).round() as i32) * 25 - 1000
}

/// Decode AC12 (Q-bit path only; Gillham returns None).
pub fn ac12_decode(field: u16) -> Option<i32> {
    if field & 0x010 == 0 {
        return None;
    }
    let n = ((field & 0xFE0) >> 1) | (field & 0x00F);
    Some(25 * n as i32 - 1000)
}

/// Decode AC13: the 25-ft form (Q=1) or the 100-ft Gillham form (Q=0).
/// None for a metric altitude (M=1), an all-zero field (altitude not
/// available) or an invalid Gillham code.
pub fn ac13_decode(field: u16) -> Option<i32> {
    if field & 0x040 != 0 {
        return None; // metric (M)
    }
    if field & 0x010 == 0 {
        return gillham_decode(field);
    }
    let n = ((field & 0x1F80) >> 2) | ((field & 0x020) >> 1) | (field & 0x00F);
    Some(25 * n as i32 - 1000)
}

/// The AC13 bits by their Mode C pulse names, MSB first:
/// C1 A1 C2 A2 C4 A4 M B1 Q(D1) B2 D2 B4 D4.
const C1: u16 = 0x1000;
const A1: u16 = 0x0800;
const C2: u16 = 0x0400;
const A2: u16 = 0x0200;
const C4: u16 = 0x0100;
const A4: u16 = 0x0080;
const B1: u16 = 0x0020;
const B2: u16 = 0x0008;
const D2: u16 = 0x0004;
const B4: u16 = 0x0002;
const D4: u16 = 0x0001;
/// The 500-ft Gray code, most significant pulse first.
const GRAY_500: [u16; 8] = [D2, D4, A1, A2, A4, B1, B2, B4];
/// The 100-ft steps inside one 500-ft band as (C1, C2, C4), in rising
/// order for an even band; an odd band runs them backwards.
const STEP_100: [(bool, bool, bool); 5] = [
    (false, false, true),
    (false, true, true),
    (false, true, false),
    (true, true, false),
    (true, false, false),
];

/// Gillham (Mode C) altitude, 100-ft steps from −1200 ft: D2..B4 count
/// 500-ft bands in Gray code, C1 C2 C4 the 100-ft step inside the band.
fn gillham_decode(field: u16) -> Option<i32> {
    let c = (field & C1 != 0, field & C2 != 0, field & C4 != 0);
    let step = STEP_100.iter().position(|s| *s == c)? as i32;
    let mut band = 0i32;
    let mut bit = false;
    for mask in GRAY_500 {
        bit ^= field & mask != 0;
        band = (band << 1) | i32::from(bit);
    }
    let step = if band & 1 == 1 { 4 - step } else { step };
    Some(band * 500 + step * 100 - 1200)
}

/// AC13 in the Gillham form for an altitude, rounded down to 100 ft; None
/// outside −1200..126,700 ft. For the simulator's older transponders.
pub fn ac13_gillham(alt_ft: i32) -> Option<u16> {
    let n = (alt_ft + 1200).div_euclid(100);
    if !(0..=1279).contains(&n) {
        return None;
    }
    let (band, step) = (n / 5, (n % 5) as usize);
    let step = if band & 1 == 1 { 4 - step } else { step };
    let gray = band ^ (band >> 1);
    let mut field = 0u16;
    for (i, mask) in GRAY_500.iter().enumerate() {
        if gray >> (7 - i) & 1 == 1 {
            field |= mask;
        }
    }
    let (c1, c2, c4) = STEP_100[step];
    for (on, mask) in [(c1, C1), (c2, C2), (c4, C4)] {
        if on {
            field |= mask;
        }
    }
    Some(field)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// From the canonical DF17 frame 8D40621D58C382D690C8AC2863A7:
    /// altitude 38000 ft encodes as AC12 = 0xC38.
    #[test]
    fn ac12_golden_38000() {
        assert_eq!(ac12(38000), Some(0xC38));
    }

    #[test]
    fn ac12_edges() {
        assert_eq!(ac12(-1000), Some(0x010)); // N=0, Q only
        assert!(ac12(50175).is_some()); // N=2047
        assert_eq!(ac12(50200), None); // N=2048 overflow
        assert_eq!(ac12(-1025), None);
    }

    #[test]
    fn ac13_layout() {
        // N=1560 (38000 ft): AC13 spreads N around M(=0) and Q(=1).
        // N = 110 0001 1000b → N[10:5]=110000, N[4]=1, N[3:0]=1000
        // field = 110000 0 1 1 1000 = 1 1000 0011 1000 = 0x1838
        assert_eq!(ac13(38000), Some(0x1838));
    }

    #[test]
    fn gillham_altitudes_decode_and_round_trip() {
        // The bottom of the scale: C4 alone is −1200 ft, then the 100-ft
        // steps 011, 010, 110, 100; the next band (B4) runs them backwards.
        assert_eq!(ac13_decode(C4), Some(-1200));
        assert_eq!(ac13_decode(C2 | C4), Some(-1100));
        assert_eq!(ac13_decode(C1), Some(-800));
        assert_eq!(ac13_decode(B4 | C1), Some(-700));
        assert_eq!(ac13_decode(B4 | C4), Some(-300));
        for alt in (-1200..=60_000).step_by(100) {
            let f = ac13_gillham(alt).expect("encodable");
            assert_eq!(f & 0x050, 0, "M and Q clear at {alt}");
            assert_eq!(ac13_decode(f), Some(alt), "field {f:#06x}");
        }
        // Neighbouring altitudes differ in one pulse: a Gray code.
        for alt in (-1200..60_000).step_by(100) {
            let d = ac13_gillham(alt).unwrap() ^ ac13_gillham(alt + 100).unwrap();
            assert_eq!(d.count_ones(), 1, "{alt} to {}", alt + 100);
        }
    }

    #[test]
    fn an_empty_or_metric_altitude_is_none() {
        assert_eq!(ac13_decode(0), None, "no altitude available");
        assert_eq!(ac13_decode(0x0040 | C4), None, "metric");
        assert_eq!(ac13_decode(C1 | C4), None, "101 is not a Gillham step");
    }

    #[test]
    fn quantize() {
        assert_eq!(quantize_25ft(38003.2), 38000);
        assert_eq!(quantize_25ft(-987.0), -975);
        assert_eq!(quantize_25ft(12.4), 0);
    }
}
