//! Downlink frame builders. Each returns the complete on-air bytes,
//! parity included — feed straight to hex encoding for the wire.

use crate::{alt, cpr, crc24};
use mb_core::Icao;

/// DF17 extended squitter, airborne position (TC 9–18), barometric altitude.
/// 14 bytes. `tc` defaults to 11 in callers (baro alt, NUC as broadcast by
/// most airliners); `odd` is the CPR format flag.
#[allow(clippy::too_many_arguments)]
pub fn df17_airborne_position(
    icao: Icao,
    ca: u8,
    tc: u8,
    alt_ft: i32,
    lat_deg: f64,
    lon_deg: f64,
    odd: bool,
) -> Option<[u8; 14]> {
    debug_assert!((9..=18).contains(&tc), "airborne position TC is 9..=18");
    let alt12 = alt::ac12(alt_ft)? as u64;
    let (yz, xz) = cpr::encode_airborne(lat_deg, lon_deg, odd);

    // ME, 56 bits: TC(5) SS(2) SAF(1) ALT12 T(1) F(1) LAT17 LON17.
    // SS (surveillance status) = 0, SAF = 0, T (UTC-synced time) = 0.
    let me: u64 = ((tc as u64) << 51)
        | (alt12 << 36)
        | ((odd as u64) << 34)
        | ((yz as u64) << 17)
        | (xz as u64);

    let mut f = [0u8; 14];
    f[0] = (17 << 3) | (ca & 0x7);
    f[1] = (icao.0 >> 16) as u8;
    f[2] = (icao.0 >> 8) as u8;
    f[3] = icao.0 as u8;
    for i in 0..7 {
        f[4 + i] = (me >> (48 - 8 * i)) as u8;
    }
    let p = crc24(&f[..11]);
    f[11] = (p >> 16) as u8;
    f[12] = (p >> 8) as u8;
    f[13] = p as u8;
    Some(f)
}

/// DF18 TIS-B fine position pair (CF=2, IMF=0), the synthetic frames
/// mlat-client emits on its Beast results output so readsb ingests MLAT
/// positions. Both frames carry the same position; ME type 18 (NUCp 0),
/// as the real client builds them (synthetic_es.py).
pub fn df18_position_pair(
    icao: Icao,
    alt_ft: i32,
    lat_deg: f64,
    lon_deg: f64,
) -> Option<[[u8; 14]; 2]> {
    let alt12 = alt::ac12(alt_ft)? as u64;
    let mut out = [[0u8; 14]; 2];
    for (i, odd) in [false, true].into_iter().enumerate() {
        let (yz, xz) = cpr::encode_airborne(lat_deg, lon_deg, odd);
        let me: u64 = (18u64 << 51)
            | (alt12 << 36)
            | ((odd as u64) << 34)
            | ((yz as u64) << 17)
            | (xz as u64);
        let f = &mut out[i];
        f[0] = (18 << 3) | 2;
        f[1] = (icao.0 >> 16) as u8;
        f[2] = (icao.0 >> 8) as u8;
        f[3] = icao.0 as u8;
        for j in 0..7 {
            f[4 + j] = (me >> (48 - 8 * j)) as u8;
        }
        let p = crc24(&f[..11]);
        f[11] = (p >> 16) as u8;
        f[12] = (p >> 8) as u8;
        f[13] = p as u8;
    }
    Some(out)
}

/// DF11 all-call reply / acquisition squitter, 7 bytes.
/// PI = parity XOR interrogator ID; spontaneous squitters use II=0,
/// so PI is the bare CRC and any receiver can recover the address.
pub fn df11(icao: Icao, ca: u8) -> [u8; 7] {
    let mut f = [0u8; 7];
    f[0] = (11 << 3) | (ca & 0x7);
    f[1] = (icao.0 >> 16) as u8;
    f[2] = (icao.0 >> 8) as u8;
    f[3] = icao.0 as u8;
    let p = crc24(&f[..4]);
    f[4] = (p >> 16) as u8;
    f[5] = (p >> 8) as u8;
    f[6] = p as u8;
    f
}

/// DF4 surveillance altitude reply, 7 bytes.
/// AP = parity XOR address — the receiver brute-recovers the address, which
/// is exactly what makes DF4 multilateratable without ADS-B.
/// fs: flight status (0 = airborne). Returns None if altitude unencodable.
pub fn df4(icao: Icao, fs: u8, alt_ft: i32) -> Option<[u8; 7]> {
    let ac13 = alt::ac13(alt_ft)? as u32;
    // First 32 bits: DF(5)=4, FS(3), DR(5)=0, UM(6)=0, AC(13).
    let head: u32 = (4u32 << 27) | ((fs as u32 & 0x7) << 24) | ac13;
    let mut f = [0u8; 7];
    f[0] = (head >> 24) as u8;
    f[1] = (head >> 16) as u8;
    f[2] = (head >> 8) as u8;
    f[3] = head as u8;
    let ap = crc24(&f[..4]) ^ icao.0;
    f[4] = (ap >> 16) as u8;
    f[5] = (ap >> 8) as u8;
    f[6] = ap as u8;
    Some(f)
}

/// Any address-parity reply mlat-client forwards for multilateration:
/// DF0 (ACAS short), DF4 (altitude), DF5 (identity), DF16 (ACAS long),
/// DF20 (Comm-B altitude), DF21 (Comm-B identity). DF 0/4/16/20 need an
/// altitude, in the 25-ft form or, with `gillham`, the 100-ft form of
/// older encoders; DF 5/21 carry squawk 7000 and take none. The long
/// formats get an empty 56-bit payload. None for another DF or an
/// unencodable altitude.
pub fn surveillance_reply(
    df: u8,
    icao: Icao,
    alt_ft: Option<i32>,
    gillham: bool,
) -> Option<Vec<u8>> {
    let long = match df {
        0 | 4 | 5 => false,
        16 | 20 | 21 => true,
        _ => return None,
    };
    let low13: u32 = match df {
        // Identity code 7000: A4 A2 A1 set in the ID13 layout.
        5 | 21 => 0x0A80,
        _ => {
            let a = alt_ft?;
            u32::from(if gillham {
                alt::ac13_gillham(a)?
            } else {
                alt::ac13(a)?
            })
        }
    };
    let head: u32 = (u32::from(df) << 27) | low13;
    let mut f = vec![0u8; if long { 14 } else { 7 }];
    f[..4].copy_from_slice(&head.to_be_bytes());
    let n = f.len();
    let ap = crc24(&f[..n - 3]) ^ icao.0;
    f[n - 3] = (ap >> 16) as u8;
    f[n - 2] = (ap >> 8) as u8;
    f[n - 1] = ap as u8;
    Some(f)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Golden test: byte-for-byte reproduction of a real captured DF17 frame
    /// (the canonical pair from the 1090 MHz literature, icao 40621D,
    /// 38000 ft). If this passes, encoder, CPR, altitude, and CRC all agree
    /// with the real world at once.
    #[test]
    fn df18_pair_is_valid_and_decodes() {
        let [even, odd] = df18_position_pair(Icao(0x4D0123), 27600, 1.29, 103.85).unwrap();
        for f in [&even, &odd] {
            assert_eq!(f[0], 0x92, "DF18, CF=2");
            assert_eq!(crc24(&f[..]), 0, "parity must validate");
        }
        let cpr_of = |f: &[u8; 14]| {
            let me = u64::from_be_bytes([0, f[4], f[5], f[6], f[7], f[8], f[9], f[10]]);
            (((me >> 17) & 0x1FFFF) as u32, (me & 0x1FFFF) as u32)
        };
        let (plat, plon) = cpr::global_decode_airborne(cpr_of(&even), cpr_of(&odd), true).unwrap();
        assert!((plat - 1.29).abs() < 0.001 && (plon - 103.85).abs() < 0.001);
    }

    #[test]
    fn golden_frame_even() {
        let f = df17_airborne_position(
            Icao(0x40621D),
            5,
            11,
            38000,
            52.2572021484375,
            3.91937255859375,
            false,
        )
        .unwrap();
        assert_eq!(hex::encode(f), "8d40621d58c382d690c8ac2863a7");
    }

    #[test]
    fn golden_frame_odd() {
        // The odd frame of the same pair; its position is the odd-based
        // global decode of the pair (the aircraft had moved slightly).
        let (lat, lon) = cpr::global_decode_airborne((93000, 51372), (74158, 50194), true).unwrap();
        let f = df17_airborne_position(Icao(0x40621D), 5, 11, 38000, lat, lon, true).unwrap();
        assert_eq!(hex::encode(f), "8d40621d58c386435cc412692ad6");
    }

    #[test]
    fn df17_zero_remainder() {
        let f = df17_airborne_position(Icao(0x3C6444), 5, 11, 35000, 47.2, -1.5, false).unwrap();
        assert_eq!(crc24(&f), 0, "a valid DF17 has zero CRC remainder");
    }

    #[test]
    fn df11_address_recoverable() {
        let f = df11(Icao(0x3C6444), 5);
        // Receiver-side recovery: CRC over first 4 bytes equals PI (II=0).
        let pi = ((f[4] as u32) << 16) | ((f[5] as u32) << 8) | f[6] as u32;
        assert_eq!(crc24(&f[..4]), pi);
        assert_eq!(f[0] >> 3, 11);
    }

    #[test]
    fn df4_address_recoverable() {
        let f = df4(Icao(0x3C6444), 0, 35000).unwrap();
        // Receiver-side recovery: CRC over the data XOR AP = address.
        let ap = ((f[4] as u32) << 16) | ((f[5] as u32) << 8) | f[6] as u32;
        assert_eq!(crc24(&f[..4]) ^ ap, 0x3C6444);
        assert_eq!(f[0] >> 3, 4);
    }
}
