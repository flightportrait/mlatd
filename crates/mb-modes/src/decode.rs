//! Frame decoding, the inverse of `frames`, for the mlatd server and for
//! tooling: DF17 airborne position (the sync source), and every reply an
//! mlat-client forwards for multilateration (`parse_mlat`).

use crate::{alt_ac12_decode, alt_ac13_decode, crc24};
use mb_core::Icao;

/// A decoded DF17 airborne position message.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Df17Airborne {
    pub icao: Icao,
    pub odd: bool,
    pub cpr_lat: u32,
    pub cpr_lon: u32,
    pub alt_ft: Option<i32>,
}

/// Parse a 14-byte DF17 airborne position frame (TC 9–18). Verifies CRC.
pub fn parse_df17_airborne(f: &[u8]) -> Option<Df17Airborne> {
    if f.len() != 14 || f[0] >> 3 != 17 || crc24(f) != 0 {
        return None;
    }
    let icao = Icao(((f[1] as u32) << 16) | ((f[2] as u32) << 8) | f[3] as u32);
    let me = u64::from_be_bytes([0, f[4], f[5], f[6], f[7], f[8], f[9], f[10]]);
    let tc = ((me >> 51) & 0x1F) as u8;
    if !(9..=18).contains(&tc) {
        return None;
    }
    let alt12 = ((me >> 36) & 0xFFF) as u16;
    Some(Df17Airborne {
        icao,
        odd: (me >> 34) & 1 == 1,
        cpr_lat: ((me >> 17) & 0x1FFFF) as u32,
        cpr_lon: (me & 0x1FFFF) as u32,
        alt_ft: alt_ac12_decode(alt12),
    })
}

/// Parse a 7-byte DF11: recover the address (PI = CRC for II=0 squitters).
pub fn parse_df11(f: &[u8]) -> Option<Icao> {
    if f.len() != 7 || f[0] >> 3 != 11 {
        return None;
    }
    Some(Icao(
        ((f[1] as u32) << 16) | ((f[2] as u32) << 8) | f[3] as u32,
    ))
}

/// Parse a 7-byte DF4 altitude reply: address recovered from AP ⊕ CRC,
/// altitude from AC13 (Q-bit path).
pub fn parse_df4(f: &[u8]) -> Option<(Icao, Option<i32>)> {
    if f.len() != 7 || f[0] >> 3 != 4 {
        return None;
    }
    let ap = ((f[4] as u32) << 16) | ((f[5] as u32) << 8) | f[6] as u32;
    let icao = Icao((crc24(&f[..4]) ^ ap) & 0xFF_FFFF);
    let head = u32::from_be_bytes([f[0], f[1], f[2], f[3]]);
    let ac13 = (head & 0x1FFF) as u16;
    Some((icao, alt_ac13_decode(ac13)))
}

/// What the server needs from a frame an mlat-client sent as `mlat`: whose
/// it is, and the altitude if the reply carries one.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MlatFrame {
    pub df: u8,
    pub icao: Icao,
    pub alt_ft: Option<i32>,
}

/// Parse any frame mlat-client forwards for multilateration. Its
/// coordinator sends DF 0, 4, 5, 16, 20 and 21 of a wanted aircraft, and
/// DF11; DF17/18 arrive when the server multilaterates ADS-B too.
///
/// DF 0/4/5/16/20/21 carry no address field: the parity is overlaid with
/// it (AP), so the address is the CRC of the rest XOR the last 24 bits.
/// That cannot be verified here; a damaged frame yields a wrong address,
/// which no second receiver reports byte for byte, so it never forms a
/// group. Altitude: the AC13 field of DF 0, 4, 16 and 20 (bits 20–32).
/// DF5 and DF21 carry the identity code instead.
///
/// 0.4.9 took DF4 and DF11 only (all the bench emitted); on real traffic
/// that dropped every ACAS reply (DF0/16), identity reply (DF5/21) and
/// Comm-B reply (DF20/21), and with them the altitude of any aircraft no
/// radar asked for it with DF4.
pub fn parse_mlat(f: &[u8]) -> Option<MlatFrame> {
    let df = df_of(f)?;
    let (short, has_alt) = match df {
        0 | 4 => (true, true),
        5 => (true, false),
        16 | 20 => (false, true),
        21 => (false, false),
        11 => {
            return parse_df11(f).map(|icao| MlatFrame {
                df,
                icao,
                alt_ft: None,
            })
        }
        17 | 18 => {
            if f.len() != 14 || crc24(f) != 0 {
                return None;
            }
            return Some(MlatFrame {
                df,
                icao: Icao(((f[1] as u32) << 16) | ((f[2] as u32) << 8) | f[3] as u32),
                alt_ft: None,
            });
        }
        _ => return None,
    };
    if f.len() != if short { 7 } else { 14 } {
        return None;
    }
    let n = f.len();
    let ap = ((f[n - 3] as u32) << 16) | ((f[n - 2] as u32) << 8) | f[n - 1] as u32;
    let icao = Icao((crc24(&f[..n - 3]) ^ ap) & 0xFF_FFFF);
    let alt_ft = if has_alt {
        let ac13 = (u16::from(f[2]) << 8 | u16::from(f[3])) & 0x1FFF;
        alt_ac13_decode(ac13)
    } else {
        None
    };
    Some(MlatFrame { df, icao, alt_ft })
}

/// Downlink format of a raw frame, if length is plausible.
pub fn df_of(f: &[u8]) -> Option<u8> {
    match f.len() {
        7 | 14 => Some(f[0] >> 3),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frames;

    #[test]
    fn df17_roundtrip() {
        let f =
            frames::df17_airborne_position(Icao(0x3C6444), 5, 11, 35000, 47.2, -1.5, true).unwrap();
        let d = parse_df17_airborne(&f).unwrap();
        assert_eq!(d.icao, Icao(0x3C6444));
        assert!(d.odd);
        assert_eq!(d.alt_ft, Some(35000));
        let (yz, xz) = crate::cpr::encode_airborne(47.2, -1.5, true);
        assert_eq!((d.cpr_lat, d.cpr_lon), (yz, xz));
    }

    #[test]
    fn df17_golden_frame() {
        let f = hex::decode("8d40621d58c382d690c8ac2863a7").unwrap();
        let d = parse_df17_airborne(&f).unwrap();
        assert_eq!(d.icao, Icao(0x40621D));
        assert!(!d.odd);
        assert_eq!((d.cpr_lat, d.cpr_lon), (93000, 51372));
        assert_eq!(d.alt_ft, Some(38000));
    }

    #[test]
    fn df4_df11_roundtrip() {
        let f = frames::df4(Icao(0x3944F1), 0, 21000).unwrap();
        assert_eq!(parse_df4(&f), Some((Icao(0x3944F1), Some(21000))));
        let f = frames::df11(Icao(0x3944F1), 5);
        assert_eq!(parse_df11(&f), Some(Icao(0x3944F1)));
    }

    #[test]
    fn every_reply_an_mlat_client_forwards_is_parsed() {
        let icao = Icao(0x3944F1);
        for df in [0u8, 4, 16, 20] {
            let f = frames::surveillance_reply(df, icao, Some(21000), false).unwrap();
            assert_eq!(f.len(), if df < 16 { 7 } else { 14 });
            assert_eq!(
                parse_mlat(&f),
                Some(MlatFrame {
                    df,
                    icao,
                    alt_ft: Some(21000)
                }),
                "DF{df}"
            );
        }
        for df in [5u8, 21] {
            let f = frames::surveillance_reply(df, icao, None, false).unwrap();
            assert_eq!(
                parse_mlat(&f),
                Some(MlatFrame {
                    df,
                    icao,
                    alt_ft: None
                }),
                "DF{df}"
            );
        }
        let f = frames::df11(icao, 5);
        assert_eq!(parse_mlat(&f).map(|m| (m.df, m.icao)), Some((11, icao)));
        // The DF4 builder and the general one agree.
        assert_eq!(
            frames::df4(icao, 0, 21000).unwrap().to_vec(),
            frames::surveillance_reply(4, icao, Some(21000), false).unwrap()
        );
    }

    #[test]
    fn a_gillham_altitude_reply_gives_its_altitude() {
        let f = frames::surveillance_reply(4, Icao(0x4B1234), Some(4500), true).unwrap();
        assert_eq!(parse_mlat(&f).unwrap().alt_ft, Some(4500));
        let f = frames::surveillance_reply(0, Icao(0x4B1234), Some(4530), true).unwrap();
        assert_eq!(parse_mlat(&f).unwrap().alt_ft, Some(4500), "100-ft steps");
    }

    #[test]
    fn frames_no_client_sends_are_refused() {
        assert_eq!(parse_mlat(&[0xC0; 14]), None, "DF24");
        assert_eq!(parse_mlat(&[0x20; 14]), None, "DF4 is 7 bytes long");
        assert_eq!(parse_mlat(&[0xA0; 7]), None, "DF20 is 14 bytes long");
        assert_eq!(parse_mlat(&[0x20; 5]), None);
    }

    #[test]
    fn corrupted_df17_rejected() {
        let mut f = hex::decode("8d40621d58c382d690c8ac2863a7").unwrap();
        f[5] ^= 0x40;
        assert!(parse_df17_airborne(&f).is_none());
    }
}
