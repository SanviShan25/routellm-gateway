//! Fast in-process detectors for structured PII and secrets. Each candidate found by a
//! regex is validated (Luhn, mod-97, Verhoeff, octet ranges...) to keep false positives
//! low: order numbers and timestamps should not be redacted as card numbers.

use std::sync::LazyLock;

use regex::Regex;

use super::Span;

struct Detector {
    entity: &'static str,
    re: Regex,
    validate: fn(&str) -> bool,
}

fn digits(s: &str) -> Vec<u32> {
    s.chars().filter_map(|c| c.to_digit(10)).collect()
}

fn luhn(s: &str) -> bool {
    let d = digits(s);
    if !(13..=19).contains(&d.len()) {
        return false;
    }
    let sum: u32 = d
        .iter()
        .rev()
        .enumerate()
        .map(|(i, &x)| {
            if i % 2 == 1 {
                let y = x * 2;
                if y > 9 {
                    y - 9
                } else {
                    y
                }
            } else {
                x
            }
        })
        .sum();
    sum.is_multiple_of(10)
}

fn iban(s: &str) -> bool {
    let compact: String = s.chars().filter(|c| !c.is_whitespace()).collect();
    if !(15..=34).contains(&compact.len()) {
        return false;
    }
    let rearranged = format!("{}{}", &compact[4..], &compact[..4]);
    let mut rem: u64 = 0;
    for c in rearranged.chars() {
        let v = match c.to_digit(36) {
            Some(v) => v as u64,
            None => return false,
        };
        rem = if v >= 10 {
            (rem * 100 + v) % 97
        } else {
            (rem * 10 + v) % 97
        };
    }
    rem == 1
}

const VERHOEFF_D: [[u8; 10]; 10] = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    [1, 2, 3, 4, 0, 6, 7, 8, 9, 5],
    [2, 3, 4, 0, 1, 7, 8, 9, 5, 6],
    [3, 4, 0, 1, 2, 8, 9, 5, 6, 7],
    [4, 0, 1, 2, 3, 9, 5, 6, 7, 8],
    [5, 9, 8, 7, 6, 0, 4, 3, 2, 1],
    [6, 5, 9, 8, 7, 1, 0, 4, 3, 2],
    [7, 6, 5, 9, 8, 2, 1, 0, 4, 3],
    [8, 7, 6, 5, 9, 3, 2, 1, 0, 4],
    [9, 8, 7, 6, 5, 4, 3, 2, 1, 0],
];
const VERHOEFF_P: [[u8; 10]; 8] = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
    [1, 5, 7, 6, 2, 8, 3, 0, 9, 4],
    [5, 8, 0, 3, 7, 9, 6, 1, 4, 2],
    [8, 9, 1, 6, 0, 4, 3, 5, 2, 7],
    [9, 4, 5, 3, 1, 2, 6, 8, 7, 0],
    [4, 2, 8, 6, 5, 7, 3, 9, 0, 1],
    [2, 7, 9, 3, 8, 0, 6, 4, 1, 5],
    [7, 0, 4, 6, 9, 1, 3, 2, 5, 8],
];

/// Aadhaar numbers carry a Verhoeff check digit.
pub fn verhoeff(s: &str) -> bool {
    let d = digits(s);
    let mut c = 0u8;
    for (i, &x) in d.iter().rev().enumerate() {
        c = VERHOEFF_D[c as usize][VERHOEFF_P[i % 8][x as usize] as usize];
    }
    d.len() == 12 && c == 0
}

fn ipv4(s: &str) -> bool {
    s.split('.')
        .all(|o| o.parse::<u16>().map(|v| v <= 255).unwrap_or(false) && (o.len() == 1 || !o.starts_with('0')))
}

fn ssn(s: &str) -> bool {
    let area: u32 = s[..3].parse().unwrap_or(0);
    area != 0 && area != 666 && area < 900 && &s[4..6] != "00" && &s[7..] != "0000"
}

fn phone(s: &str) -> bool {
    let n = digits(s).len();
    if !(10..=13).contains(&n) {
        return false;
    }
    let has_sep = s.chars().any(|c| matches!(c, ' ' | '-' | '.' | '(' | ')'));
    // A bare 10-digit run is only a phone number if it looks like an Indian mobile.
    s.starts_with('+') || has_sep || (n == 10 && matches!(s.chars().next(), Some('6'..='9')))
}

fn always(_: &str) -> bool {
    true
}

static DETECTORS: LazyLock<Vec<Detector>> = LazyLock::new(|| {
    let d = |entity, re: &str, validate| Detector {
        entity,
        re: Regex::new(re).unwrap(),
        validate,
    };
    vec![
        d(
            "API_KEY",
            r"\b(?:sk-(?:ant-|proj-)?[A-Za-z0-9_-]{20,}|AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{36,}|xox[abprs]-[A-Za-z0-9-]{10,}|AIza[0-9A-Za-z_-]{35}|rlg-[a-f0-9]{64})",
            always,
        ),
        d(
            "EMAIL_ADDRESS",
            r"(?i)\b[a-z0-9._%+-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,}\b",
            always,
        ),
        d("CREDIT_CARD", r"\b\d(?:[ -]?\d){12,18}\b", luhn),
        d(
            "IBAN_CODE",
            r"\b[A-Z]{2}\d{2}(?: ?[A-Z0-9]{4}){2,7}(?: ?[A-Z0-9]{1,4})?\b",
            iban,
        ),
        d("IN_AADHAAR", r"\b[2-9]\d{3}[ -]?\d{4}[ -]?\d{4}\b", verhoeff),
        d("US_SSN", r"\b\d{3}-\d{2}-\d{4}\b", ssn),
        d("IN_PAN", r"\b[A-Z]{3}[PCHFATBLJG][A-Z]\d{4}[A-Z]\b", always),
        d("PHONE_NUMBER", r"\+?\(?\d[\d ().-]{8,17}\d\b", phone),
        d("IP_ADDRESS", r"\b(?:\d{1,3}\.){3}\d{1,3}\b", ipv4),
    ]
});

/// Detector order is priority order: earlier detectors win overlaps.
pub fn detect(text: &str) -> Vec<Span> {
    let mut out = Vec::new();
    for (priority, det) in DETECTORS.iter().enumerate() {
        for m in det.re.find_iter(text) {
            // `\b` cannot anchor a leading '+': reject matches glued to a word.
            if m.start() > 0 && text[..m.start()].chars().last().is_some_and(|c| c.is_alphanumeric()) {
                continue;
            }
            if (det.validate)(m.as_str()) {
                out.push(Span {
                    start: m.start(),
                    end: m.end(),
                    entity: det.entity.to_string(),
                    score: 1.0,
                    priority: priority as u8,
                });
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn found(text: &str) -> Vec<(String, String)> {
        let mut spans = detect(text);
        spans.sort_by_key(|s| s.start);
        spans
            .into_iter()
            .map(|s| (s.entity, text[s.start..s.end].to_string()))
            .collect()
    }

    fn has(text: &str, entity: &str, value: &str) -> bool {
        found(text).iter().any(|(e, v)| e == entity && v == value)
    }

    /// Appends a valid Verhoeff check digit.
    fn with_verhoeff(base: &str) -> String {
        (0..10).map(|c| format!("{base}{c}")).find(|s| verhoeff(s)).unwrap()
    }

    #[test]
    fn detects_structured_pii() {
        assert!(has(
            "mail sanvi.shan+test@example.co.in now",
            "EMAIL_ADDRESS",
            "sanvi.shan+test@example.co.in"
        ));
        assert!(has(
            "card 4111 1111 1111 1111 exp",
            "CREDIT_CARD",
            "4111 1111 1111 1111"
        ));
        assert!(has("card 4111-1111-1111-1111", "CREDIT_CARD", "4111-1111-1111-1111"));
        assert!(has(
            "iban GB82 WEST 1234 5698 7654 32 ok",
            "IBAN_CODE",
            "GB82 WEST 1234 5698 7654 32"
        ));
        assert!(has("ssn 123-45-6789", "US_SSN", "123-45-6789"));
        assert!(has("pan ABCPE1234F", "IN_PAN", "ABCPE1234F"));
        assert!(has("call +91 98765 43210 today", "PHONE_NUMBER", "+91 98765 43210"));
        assert!(has("call (415) 555-0132", "PHONE_NUMBER", "(415) 555-0132"));
        assert!(has("mobile 9876543210", "PHONE_NUMBER", "9876543210"));
        assert!(has("from 192.168.10.254", "IP_ADDRESS", "192.168.10.254"));
        assert!(has(
            "key sk-proj-abcdefghijklmnopqrstuvwx1234",
            "API_KEY",
            "sk-proj-abcdefghijklmnopqrstuvwx1234"
        ));
        assert!(has("key AKIAIOSFODNN7EXAMPLE", "API_KEY", "AKIAIOSFODNN7EXAMPLE"));
        let aadhaar = with_verhoeff("23412341234");
        let spaced = format!("{} {} {}", &aadhaar[..4], &aadhaar[4..8], &aadhaar[8..]);
        assert!(has(&format!("aadhaar {spaced}"), "IN_AADHAAR", &spaced));
    }

    #[test]
    fn ignores_lookalikes() {
        // Fails Luhn, invalid IP octet, invalid SSN area, plain IDs and dates.
        assert!(found("order 4111 1111 1111 1112")
            .iter()
            .all(|(e, _)| e != "CREDIT_CARD"));
        assert!(found("version 10.300.1.1").is_empty());
        assert!(found("ref 000-12-3456").is_empty());
        assert!(
            found("order id 1234567890 on 2024-03-15").is_empty(),
            "{:?}",
            found("order id 1234567890 on 2024-03-15")
        );
        assert!(found("SELECT * FROM orders WHERE total > 1000 LIMIT 50").is_empty());
        assert!(found("invoice 202403151230").is_empty());
    }

    #[test]
    fn checksums() {
        assert!(luhn("4111111111111111"));
        assert!(!luhn("4111111111111112"));
        assert!(iban("DE89370400440532013000"));
        assert!(!iban("DE89370400440532013001"));
        assert!(!verhoeff("234123412340") || !verhoeff("234123412341"));
    }
}
