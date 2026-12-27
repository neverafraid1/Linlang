/// Build a compact, spec-compliant TrueType (`.ttf`) binary in memory with
/// curved quadratic Bézier arch contours (`move_to`, `line_to`, `quad_to`, `close`),
/// empty-outline space glyphs for `' '`, Format 12 Unicode `cmap`, and
/// Format 0 horizontal `kern` pairs.
pub(crate) fn build_test_ttf_bytes(
    chars: &[(char, u16)],
    kern_pairs: &[(char, char, i16)],
) -> Vec<u8> {
    let mut sorted_chars: Vec<(char, u16)> = chars.to_vec();
    sorted_chars.sort_by_key(|&(ch, _)| u32::from(ch));
    sorted_chars.dedup_by_key(|(ch, _)| u32::from(*ch));

    let num_glyphs = u16::try_from(1 + sorted_chars.len()).unwrap();
    let arch = make_curved_arch_glyph();

    let mut glyf = Vec::new();
    let mut loca_offsets = vec![0u32];
    let mut hmtx = Vec::new();

    // Glyph 0: .notdef
    glyf.extend_from_slice(&arch);
    loca_offsets.push(u32::try_from(glyf.len()).unwrap());
    push_u16(&mut hmtx, 600);
    push_i16(&mut hmtx, 60);

    let mut char_to_gid = std::collections::HashMap::new();
    let mut cmap_groups = Vec::with_capacity(sorted_chars.len());
    for (idx, &(ch, adv)) in sorted_chars.iter().enumerate() {
        let gid = u16::try_from(idx + 1).unwrap();
        char_to_gid.insert(ch, gid);
        if ch == ' ' {
            loca_offsets.push(u32::try_from(glyf.len()).unwrap());
            push_u16(&mut hmtx, adv);
            push_i16(&mut hmtx, 0);
        } else {
            glyf.extend_from_slice(&arch);
            loca_offsets.push(u32::try_from(glyf.len()).unwrap());
            push_u16(&mut hmtx, adv);
            push_i16(&mut hmtx, 60);
        }
        let cp = u32::from(ch);
        cmap_groups.push((cp, cp, u32::from(gid)));
    }

    let mut loca = Vec::with_capacity(loca_offsets.len() * 4);
    for off in loca_offsets {
        push_u32(&mut loca, off);
    }

    let head = build_head_table();
    let hhea = build_hhea_table(num_glyphs);
    let maxp = build_maxp_table(num_glyphs);
    let cmap = build_cmap_format12_table(&cmap_groups);
    let kern = build_kern_format0_table(kern_pairs, &char_to_gid);

    let mut tables: Vec<([u8; 4], Vec<u8>)> = vec![
        (*b"cmap", cmap),
        (*b"glyf", glyf),
        (*b"head", head),
        (*b"hhea", hhea),
        (*b"hmtx", hmtx),
        (*b"kern", kern),
        (*b"loca", loca),
        (*b"maxp", maxp),
    ];
    tables.sort_by_key(|(tag, _)| *tag);

    assemble_sfnt(&tables)
}

fn make_curved_arch_glyph() -> Vec<u8> {
    let mut out = Vec::new();
    push_i16(&mut out, 1); // numberOfContours
    push_i16(&mut out, 60); // xMin
    push_i16(&mut out, 0); // yMin
    push_i16(&mut out, 540); // xMax
    push_i16(&mut out, 720); // yMax
    push_u16(&mut out, 4); // endPtsOfContours[0] = 4 (5 points)
    push_u16(&mut out, 0); // instructionLength = 0
    // Point 2 is off-curve (0x00) to exercise quadratic Bézier outlining.
    out.extend_from_slice(&[0x01, 0x01, 0x00, 0x01, 0x01]);
    for dx in [60i16, 0, 240, 240, 0] {
        push_i16(&mut out, dx);
    }
    for dy in [0i16, 560, 160, -160, -560] {
        push_i16(&mut out, dy);
    }
    while out.len() % 4 != 0 {
        out.push(0);
    }
    out
}

fn build_head_table() -> Vec<u8> {
    let mut head = Vec::with_capacity(54);
    push_u32(&mut head, 0x0001_0000); // version 1.0
    push_u32(&mut head, 0x0001_0000); // fontRevision
    push_u32(&mut head, 0); // checkSumAdjustment
    push_u32(&mut head, 0x5F0F_3CF5); // magicNumber
    push_u16(&mut head, 0x000B); // flags
    push_u16(&mut head, 1000); // unitsPerEm
    head.extend_from_slice(&[0u8; 16]); // created + modified
    push_i16(&mut head, 0); // xMin
    push_i16(&mut head, -200); // yMin
    push_i16(&mut head, 600); // xMax
    push_i16(&mut head, 800); // yMax
    push_u16(&mut head, 0); // macStyle
    push_u16(&mut head, 8); // lowestRecPPEM
    push_i16(&mut head, 2); // fontDirectionHint
    push_i16(&mut head, 1); // indexToLocFormat (long u32)
    push_i16(&mut head, 0); // glyphDataFormat
    head
}

fn build_hhea_table(num_glyphs: u16) -> Vec<u8> {
    let mut hhea = Vec::with_capacity(36);
    push_u32(&mut hhea, 0x0001_0000); // version 1.0
    push_i16(&mut hhea, 800); // ascender
    push_i16(&mut hhea, -200); // descender
    push_i16(&mut hhea, 0); // lineGap
    push_u16(&mut hhea, 1000); // advanceWidthMax
    push_i16(&mut hhea, 0); // minLeftSideBearing
    push_i16(&mut hhea, 0); // minRightSideBearing
    push_i16(&mut hhea, 600); // xMaxExtent
    push_i16(&mut hhea, 1); // caretSlopeRise
    push_i16(&mut hhea, 0); // caretSlopeRun
    push_i16(&mut hhea, 0); // caretOffset
    hhea.extend_from_slice(&[0u8; 8]); // reserved
    push_i16(&mut hhea, 0); // metricDataFormat
    push_u16(&mut hhea, num_glyphs); // numberOfHMetrics
    hhea
}

fn build_maxp_table(num_glyphs: u16) -> Vec<u8> {
    let mut maxp = Vec::with_capacity(32);
    push_u32(&mut maxp, 0x0001_0000); // version 1.0
    push_u16(&mut maxp, num_glyphs);
    push_u16(&mut maxp, 8); // maxPoints
    push_u16(&mut maxp, 1); // maxContours
    maxp.extend_from_slice(&[0u8; 22]);
    maxp
}

fn build_cmap_format12_table(groups: &[(u32, u32, u32)]) -> Vec<u8> {
    let mut cmap = Vec::new();
    push_u16(&mut cmap, 0); // version
    push_u16(&mut cmap, 1); // numTables
    push_u16(&mut cmap, 0); // platformID = Unicode
    push_u16(&mut cmap, 4); // encodingID = Unicode 2.0+ full
    push_u32(&mut cmap, 12); // subtable offset

    push_u16(&mut cmap, 12); // format 12
    push_u16(&mut cmap, 0); // reserved
    push_u32(&mut cmap, u32::try_from(16 + 12 * groups.len()).unwrap());
    push_u32(&mut cmap, 0); // language
    push_u32(&mut cmap, u32::try_from(groups.len()).unwrap());
    for &(start, end, gid) in groups {
        push_u32(&mut cmap, start);
        push_u32(&mut cmap, end);
        push_u32(&mut cmap, gid);
    }
    cmap
}

fn build_kern_format0_table(
    kern_pairs: &[(char, char, i16)],
    char_to_gid: &std::collections::HashMap<char, u16>,
) -> Vec<u8> {
    let mut resolved: Vec<(u16, u16, i16)> = kern_pairs
        .iter()
        .filter_map(|&(l, r, val)| Some((*char_to_gid.get(&l)?, *char_to_gid.get(&r)?, val)))
        .collect();
    resolved.sort_by_key(|&(l, r, _)| (l, r));
    resolved.dedup_by_key(|(l, r, _)| (*l, *r));

    let n_pairs = u16::try_from(resolved.len()).unwrap();
    let (search_range, entry_selector, range_shift) = if n_pairs == 0 {
        (0u16, 0u16, 0u16)
    } else {
        let pow2 = 1u16 << n_pairs.ilog2();
        let sr = pow2 * 6;
        let es = u16::try_from(n_pairs.ilog2()).unwrap();
        let rs = n_pairs * 6 - sr;
        (sr, es, rs)
    };

    let mut kern = Vec::new();
    push_u16(&mut kern, 0); // table version 0
    push_u16(&mut kern, 1); // nTables = 1
    push_u16(&mut kern, 0); // subtable version 0
    push_u16(&mut kern, 14 + 6 * n_pairs); // subtable byte length
    push_u16(&mut kern, 0x0001); // format 0, horizontal, non-cross-stream
    push_u16(&mut kern, n_pairs);
    push_u16(&mut kern, search_range);
    push_u16(&mut kern, entry_selector);
    push_u16(&mut kern, range_shift);
    for (l, r, val) in resolved {
        push_u16(&mut kern, l);
        push_u16(&mut kern, r);
        push_i16(&mut kern, val);
    }
    kern
}

fn assemble_sfnt(tables: &[([u8; 4], Vec<u8>)]) -> Vec<u8> {
    let num_tables = u16::try_from(tables.len()).unwrap();
    let pow2 = 1u16 << num_tables.ilog2();
    let search_range = pow2 * 16;
    let entry_selector = u16::try_from(num_tables.ilog2()).unwrap();
    let range_shift = num_tables * 16 - search_range;

    let mut out = Vec::new();
    push_u32(&mut out, 0x0001_0000);
    push_u16(&mut out, num_tables);
    push_u16(&mut out, search_range);
    push_u16(&mut out, entry_selector);
    push_u16(&mut out, range_shift);

    let dir_start = out.len();
    out.resize(dir_start + usize::from(num_tables) * 16, 0);

    for (idx, (tag, data)) in tables.iter().enumerate() {
        let offset = u32::try_from(out.len()).unwrap();
        let length = u32::try_from(data.len()).unwrap();
        let mut padded = data.clone();
        while padded.len() % 4 != 0 {
            padded.push(0);
        }
        let checksum = padded.as_chunks::<4>().0.iter().fold(0u32, |acc, chunk| {
            acc.wrapping_add(u32::from_be_bytes(*chunk))
        });
        out.extend_from_slice(&padded);

        let rec = dir_start + idx * 16;
        out[rec..rec + 4].copy_from_slice(tag);
        out[rec + 4..rec + 8].copy_from_slice(&checksum.to_be_bytes());
        out[rec + 8..rec + 12].copy_from_slice(&offset.to_be_bytes());
        out[rec + 12..rec + 16].copy_from_slice(&length.to_be_bytes());
    }
    out
}

fn push_u16(buf: &mut Vec<u8>, v: u16) {
    buf.extend_from_slice(&v.to_be_bytes());
}

fn push_i16(buf: &mut Vec<u8>, v: i16) {
    buf.extend_from_slice(&v.to_be_bytes());
}

fn push_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_be_bytes());
}
