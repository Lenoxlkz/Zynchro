//! Normalización de códigos de sala compartida Metrolist ↔ BitChord.
//!
//! BitChord normaliza códigos: mayúsculas, descarta todo lo que no sea
//! alfanumérico, y asigna las letras ambiguas a dígitos (`O→0`, `I→1`, `L→1`).
//! Metrolist solo fuerza mayúsculas. El puente aplica la regla más laxa
//! (BitChord) en todos los puntos de entrada de ambos protocolos, de modo que
//! una sala creada desde Metrolist pueda abrirse desde BitChord y viceversa.

/// Alfabeto de generación común: 31 caracteres, sin `O`, `I`, `L` y sin
/// caracteres ambiguos al margen de mayúsculas/dígitos.
pub const CODE_ALPHABET: &str = "1234567890QWERTYUPASDFGHJKZXCVBNM";
/// Longitud de código de BitChord; el puente genera siempre esta longitud para
/// compatibilidad bidireccional.
pub const CODE_LENGTH: usize = 6;

/// Normaliza un código de sala con la regla BitChord (la más laxa):
/// mayúsculas, se descartan los caracteres no alfanuméricos y `O/I/L` se
/// convierten en `0/1`.
pub fn normalize_code(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for c in input.chars() {
        if !c.is_ascii_alphanumeric() {
            continue;
        }
        match c.to_ascii_uppercase() {
            'O' => out.push('0'),
            'I' | 'L' => out.push('1'),
            other => out.push(other),
        }
    }
    out
}

/// Comprueba que un código ya normalizado es válido para ambos protocolos.
pub fn is_valid_code(normalized: &str) -> bool {
    normalized.len() == CODE_LENGTH
        && normalized
            .bytes()
            .all(|b| CODE_ALPHABET.contains(b as char))
}

/// Genera un código aleatorio de `CODE_LENGTH` caracteres del alfabeto común
/// (sin `O`, `I`, `L`).
pub fn generate_code() -> String {
    let alphabet = CODE_ALPHABET.as_bytes();
    let limit = 256 - 256 % alphabet.len();
    let mut code = String::with_capacity(CODE_LENGTH);
    while code.len() < CODE_LENGTH {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).expect("OS randomness unavailable");
        for byte in bytes {
            if (byte as usize) < limit && code.len() < CODE_LENGTH {
                code.push(alphabet[byte as usize % alphabet.len()] as char);
            }
        }
    }
    code
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normaliza_separadores_caso_y_ambiguos() {
        // Casos de `codes_test.go` de BitChord.
        assert_eq!(normalize_code("abc-def"), "ABCDEF");
        assert_eq!(normalize_code(" 123 456 "), "123456");
        assert_eq!(normalize_code("o 1 l i"), "0111");
        assert_eq!(normalize_code("OIL"), "011");
        assert_eq!(normalize_code("a/b.c"), "ABC");
        // Metrolist purga a mayúsculas y solo permite hasta 10 caracteres.
        assert_eq!(normalize_code("qw7ghk"), "QW7GHK");
    }

    #[test]
    fn codigo_generado_es_valido_y_sin_ambiguos() {
        for _ in 0..100 {
            let code = generate_code();
            assert!(is_valid_code(&code), "{code}");
            assert!(!code.contains(['O', 'I', 'L']));
        }
    }
}
