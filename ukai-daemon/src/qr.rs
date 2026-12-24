use qrcode::{Color, EcLevel, QrCode};
use ukai_protocol::DARK_MODULE;

const LIGHT_MODULE: &str = ".";

/// As in [`ukai_protocol::Invitation::qr`].
pub(crate) fn qr(text: &str) -> Vec<String> {
    let Ok(code) = QrCode::with_error_correction_level(text, EcLevel::L) else {
        return Vec::new();
    };
    let row = |row: &[Color]| {
        let modules = row
            .iter()
            .map(|module| module.select(DARK_MODULE, LIGHT_MODULE));
        modules.collect()
    };
    code.to_colors().chunks(code.width()).map(row).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_that_fits_no_code_has_none() {
        assert!(qr(&"a".repeat(5000)).is_empty());
        let code = qr("ukai1");
        assert!(code.iter().all(|row| row.len() == code.len()));
        // The corner that a camera looks for.
        assert!(code[0].starts_with("#######."), "{}", code[0]);
    }
}
