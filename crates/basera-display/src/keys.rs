//! Key chords and characters as X keysyms.

pub const RETURN: u32 = 0xff0d;
pub const TAB: u32 = 0xff09;
pub const SHIFT_L: u32 = 0xffe1;

const ALIASES: &[(&str, u32)] = &[
    ("ctrl", 0xffe3),
    ("control", 0xffe3),
    ("alt", 0xffe9),
    ("shift", SHIFT_L),
    ("super", 0xffeb),
    ("meta", 0xffeb),
    ("cmd", 0xffeb),
    ("win", 0xffeb),
    ("enter", RETURN),
    ("esc", 0xff1b),
    ("del", 0xffff),
    ("pageup", 0xff55),
    ("page_up", 0xff55),
    ("pagedown", 0xff56),
    ("page_down", 0xff56),
];

const NAMES: &[(&str, u32)] = &[
    ("Return", RETURN),
    ("Escape", 0xff1b),
    ("Tab", TAB),
    ("BackSpace", 0xff08),
    ("Delete", 0xffff),
    ("Insert", 0xff63),
    ("Home", 0xff50),
    ("End", 0xff57),
    ("Prior", 0xff55),
    ("Next", 0xff56),
    ("Left", 0xff51),
    ("Up", 0xff52),
    ("Right", 0xff53),
    ("Down", 0xff54),
    ("Menu", 0xff67),
    ("Print", 0xff61),
    ("Pause", 0xff13),
    ("Scroll_Lock", 0xff14),
    ("Num_Lock", 0xff7f),
    ("Caps_Lock", 0xffe5),
    ("KP_Enter", 0xff8d),
    ("Shift_L", SHIFT_L),
    ("Shift_R", 0xffe2),
    ("Control_L", 0xffe3),
    ("Control_R", 0xffe4),
    ("Meta_L", 0xffe7),
    ("Meta_R", 0xffe8),
    ("Alt_L", 0xffe9),
    ("Alt_R", 0xffea),
    ("Super_L", 0xffeb),
    ("Super_R", 0xffec),
    ("space", 0x20),
    ("exclam", 0x21),
    ("quotedbl", 0x22),
    ("numbersign", 0x23),
    ("dollar", 0x24),
    ("percent", 0x25),
    ("ampersand", 0x26),
    ("apostrophe", 0x27),
    ("parenleft", 0x28),
    ("parenright", 0x29),
    ("asterisk", 0x2a),
    ("plus", 0x2b),
    ("comma", 0x2c),
    ("minus", 0x2d),
    ("period", 0x2e),
    ("slash", 0x2f),
    ("colon", 0x3a),
    ("semicolon", 0x3b),
    ("less", 0x3c),
    ("equal", 0x3d),
    ("greater", 0x3e),
    ("question", 0x3f),
    ("at", 0x40),
    ("bracketleft", 0x5b),
    ("backslash", 0x5c),
    ("bracketright", 0x5d),
    ("asciicircum", 0x5e),
    ("underscore", 0x5f),
    ("grave", 0x60),
    ("braceleft", 0x7b),
    ("bar", 0x7c),
    ("braceright", 0x7d),
    ("asciitilde", 0x7e),
];

const F1: u32 = 0xffbe;

/// The keysym a typed character sends: `\n` is Return, `\t` Tab, other control characters none.
pub fn char_keysym(c: char) -> Option<u32> {
    match c {
        '\n' => Some(RETURN),
        '\t' => Some(TAB),
        c if c.is_control() => None,
        // Latin-1 keysyms are the code point; the rest are Unicode keysyms.
        c if (c as u32) <= 0xff => Some(c as u32),
        c => Some(0x0100_0000 + c as u32),
    }
}

/// One key's keysym: an alias, an X keysym name (both ignoring case), F1 to F24, or a single
/// character.
pub fn keysym(name: &str) -> Option<u32> {
    let mut chars = name.chars();
    if let (Some(c), None) = (chars.next(), chars.next()) {
        return char_keysym(c);
    }
    if let Some(n) = name
        .strip_prefix(['f', 'F'])
        .and_then(|n| n.parse::<u32>().ok())
        .filter(|n| (1..=24).contains(n))
    {
        return Some(F1 + n - 1);
    }
    ALIASES
        .iter()
        .chain(NAMES)
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| *v)
}

/// A chord like `ctrl+shift+t`: its keysyms in the order they are pressed.
pub fn chord(keys: &str) -> Result<Vec<u32>, String> {
    // Errors name the part by position, never by text: keys can be a typed secret.
    keys.split('+')
        .enumerate()
        .map(|(n, k)| {
            let k = k.trim();
            if k.is_empty() {
                return Err(format!(
                    "part {} of the chord is empty; write + as \"plus\"",
                    n + 1
                ));
            }
            keysym(k).ok_or_else(|| format!("part {} of the chord is not a key name", n + 1))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chords_parse_aliases_names_and_characters() {
        assert_eq!(chord("ctrl+shift+t"), Ok(vec![0xffe3, SHIFT_L, 0x74]));
        assert_eq!(chord("Return"), Ok(vec![RETURN]));
        assert_eq!(chord("alt+F4"), Ok(vec![0xffe9, 0xffc1]));
        assert_eq!(chord("CTRL + Page_Down"), Ok(vec![0xffe3, 0xff56]));
        assert_eq!(chord("super"), Ok(vec![0xffeb]));
        assert_eq!(chord("f24"), Ok(vec![0xffd5]));
        assert_eq!(chord("ctrl+plus"), Ok(vec![0xffe3, 0x2b]));
        assert_eq!(chord("A"), Ok(vec![0x41]));
        assert_eq!(chord("backspace"), Ok(vec![0xff08]));
    }

    #[test]
    fn bad_chords_name_the_part_never_its_text() {
        let e = chord("ctrl+hunter2").unwrap_err();
        assert!(e.contains("part 2") && !e.contains("hunter2"), "{e}");
        assert!(chord("ctrl++").is_err());
        assert!(chord("f25").is_err());
    }

    #[test]
    fn characters_map_to_latin1_or_unicode_keysyms() {
        assert_eq!(char_keysym('a'), Some(0x61));
        assert_eq!(char_keysym('é'), Some(0xe9));
        assert_eq!(char_keysym('€'), Some(0x0100_20ac));
        assert_eq!(char_keysym('\n'), Some(RETURN));
        assert_eq!(char_keysym('\t'), Some(TAB));
        assert_eq!(char_keysym('\u{7}'), None);
    }
}
