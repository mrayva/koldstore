use koldstore_sortkey::{
    index_codec_version, is_printed_text_type, printed_text_codec, SortKeyType, CODEC_VERSION,
    PRINTED_TEXT_CODEC_BASE,
};

#[test]
fn printed_text_types_are_text_bounded_and_formatted() {
    // inet, cidr, macaddr, macaddr8, time, timetz, int4range, int8range, daterange, tsrange
    for oid in [869, 650, 829, 774, 1083, 1266, 3904, 3926, 3912, 3908] {
        assert!(is_printed_text_type(oid), "{oid}");
        assert_eq!(SortKeyType::from_type_oid_for_bounds(oid), Some(SortKeyType::Text), "{oid}");
    }
    // raw text and digits: text, char(n), name, oid, bit, varbit; and non-text types
    for oid in [25, 1042, 19, 26, 1560, 1562, 20, 1184, 2950, 1700] {
        assert!(!is_printed_text_type(oid), "{oid}");
    }
}

#[test]
fn codec_versions_separate_majors_and_never_meet_the_plain_codec() {
    assert_eq!(printed_text_codec(18), 1018);
    assert_ne!(printed_text_codec(18), printed_text_codec(19));
    assert_ne!(printed_text_codec(18), PRINTED_TEXT_CODEC_BASE);
    assert_ne!(printed_text_codec(18), CODEC_VERSION);
    // non-key printed text is tagged; keys and other types keep the plain codec
    assert_eq!(index_codec_version(869, false, 18), 1018);
    assert_eq!(index_codec_version(869, true, 18), CODEC_VERSION);
    assert_eq!(index_codec_version(25, false, 18), CODEC_VERSION);
    assert_eq!(index_codec_version(20, false, 18), CODEC_VERSION);
}
