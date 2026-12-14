use unicode_normalization::UnicodeNormalization;

pub(crate) fn normalize(text: &str) -> String {
    text.nfkc()
        .flat_map(char::to_lowercase)
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

pub(crate) fn terms(query: &str) -> Vec<String> {
    let mut terms: Vec<_> = normalize(query)
        .split(' ')
        .filter(|term| !term.is_empty())
        .map(str::to_owned)
        .collect();
    terms.sort_unstable();
    terms.dedup();
    terms
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_applies_nfkc_lowercase_and_collapses_spaces() {
        assert_eq!(normalize("ＷＯＷ！"), "wow!");
        assert_eq!(normalize("ｶﾀｶﾅ"), "カタカナ");
        assert_eq!(normalize("  Hello\u{3000}\n World  "), "hello world");
    }
}
