//! Códigos de sala compartida Metrolist ↔ BitChord: un código canónico por
//! sala, dos caras públicas según el protocolo de entrada.
//!
//! Metrolist valida `^[A-Za-z0-9]{8}$` en el cliente (8 celdas al unirse) y
//! BitChord `CODE_LENGTH = 6` (el input trunca a 6 y `doJoinOnServer` rechaza
//! cualquier otra longitud). El código lo genera el servidor en ambos, así
//! que el puente genera **8 caracteres canónicos** y publica a BitChord el
//! **alias de 6 = primeros 6 caracteres**. El propio input de BitChord ya
//! trunca a 6 un código de 8 mecanografiado, de modo que el prefijo es
//! exactamente lo que le llega al servidor cuando alguien comparte el código
//! Metrolist a mano.
//!
//! BitChord normaliza (`O→0`, `I/L→1`, mayúsculas); Metrolist solo fuerza
//! mayúsculas. Ambos alfabetos excluyen las letras ambiguas. La resolución de
//! un alias de 6 exige prefijo único entre las salas vivas; la creación de
//! salas rechaza candidatos cuyo alias de 6 choque con una sala viva.

/// Alfabeto de generación común: 31 caracteres, sin `O`, `I`, `L` y sin
/// caracteres ambiguos al margen de mayúsculas/dígitos.
pub const CODE_ALPHABET: &str = "1234567890QWERTYUPASDFGHJKZXCVBNM";
/// Longitud canónica (la que exige el cliente Metrolist al unirse).
pub const CODE_LENGTH: usize = 8;
/// Longitud del alias BitChord (la que exige su input y `doJoinOnServer`).
pub const ALIAS_LENGTH: usize = 6;
/// Relleno «00» que añade un invitado BitChord al compartir su código de 6
/// con un usuario Metrolist (que teclea 8 celdas).
pub const PADDING_DIGITS: &str = "00";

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

/// Comprueba que un código ya normalizado es válido como canónico (8) o como
/// alias BitChord (6): alfabeto común y longitud admitida por algún cliente.
pub fn is_valid_code(normalized: &str) -> bool {
    (normalized.len() == CODE_LENGTH || normalized.len() == ALIAS_LENGTH)
        && normalized
            .bytes()
            .all(|b| CODE_ALPHABET.contains(b as char))
}

/// Alias BitChord de un código canónico: sus primeros `ALIAS_LENGTH`
/// caracteres (el input de BitChord ya trunca a 6, así que comparte el
/// mismo recorte).
pub fn alias_of(code: &str) -> &str {
    &code[..code.len().min(ALIAS_LENGTH)]
}

/// Resuelve una entrada normalizada de BitChord (alias de 6) al código
/// canónico de la sala viva: prefijo único entre las salas registradas. Una
/// entrada de 8 se acepta tal cual (ya es canónica). Las salas persistidas
/// por versiones anteriores con código de 6 se aceptan como canónicas.
///
/// Truco «00» para invitar de BitChord a Metrolist: como el input de
/// Metrolist exige 8 caracteres, un invitado BitChord comparte su código
/// de 6 **añadiendo “00” al final** («Seis dígitos funcionan en todas
/// partes. Metrolist usa el mismo código con 00»); aquí se revierte ese
/// relleno — un 8 terminado en 00 sin sala exacta se reintenta con su
/// prefijo de 6 como alias BitChord.
pub fn resolve_alias<'a>(
    input: &str,
    registered: impl Iterator<Item = &'a str> + Clone,
) -> Option<String> {
    // «00» de relleno (truco BitChord→Metrolist): un 8 terminado en 00 se
    // prueba primero tal cual (puede ser un canónico legítimo) y, si no
    // existe sala exacta, se reintenta con su prefijo de 6 como alias.
    let padded = input.len() == CODE_LENGTH && input.ends_with(PADDING_DIGITS);
    if padded {
        let mut exact = None;
        for code in registered.clone() {
            if code == input {
                exact = Some(code.to_string());
                break;
            }
        }
        if exact.is_some() {
            return exact;
        }
        let stripped = &input[..ALIAS_LENGTH];
        return resolve_alias_exact(stripped, registered);
    }
    resolve_alias_exact(input, registered)
}

/// Resolución sin relleno: exacta, canónica de 8 o prefijo único de 6.
fn resolve_alias_exact<'a>(
    input: &str,
    registered: impl Iterator<Item = &'a str>,
) -> Option<String> {
    let mut exact = None;
    let mut prefix: Option<String> = None;
    let mut prefix_count = 0usize;
    for code in registered {
        if code == input {
            exact = Some(code.to_string());
            break;
        }
        if input.len() == ALIAS_LENGTH && code.starts_with(input) {
            prefix = Some(code.to_string());
            prefix_count += 1;
        }
    }
    if exact.is_some() {
        return exact;
    }
    if input.len() == CODE_LENGTH {
        return Some(input.to_string());
    }
    match prefix_count {
        1 => prefix,
        _ => None,
    }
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
            assert_eq!(code.len(), CODE_LENGTH);
        }
    }

    #[test]
    fn alias_de_canonico_es_prefijo_de_seis() {
        let code = "QW7GHK42";
        assert_eq!(alias_of(code), "QW7GHK");
        // Un código más corto (no debería existir) no se corta en exceso.
        assert_eq!(alias_of("QW7G"), "QW7G");
    }

    #[test]
    fn valida_canonico_de_ocho_y_alias_de_seis() {
        assert!(is_valid_code("QW7GHK42"));
        assert!(is_valid_code("QW7GHK"));
        assert!(!is_valid_code("QW7GH"));
        assert!(!is_valid_code("QW7GHK421"));
        // Letras ambiguas fuera del alfabeto común.
        assert!(!is_valid_code("O12345"));
    }

    #[test]
    fn resuelve_alias_de_seis_por_prefijo_unico() {
        // Alias de 6 → prefijo único.
        assert_eq!(
            resolve_alias("QW7GHK", ["QW7GHK42", "ZXCVBN90"].into_iter()).as_deref(),
            Some("QW7GHK42")
        );
        // Canónico de 8 directo.
        assert_eq!(
            resolve_alias("ZXCVBN90", ["QW7GHK42", "ZXCVBN90"].into_iter()).as_deref(),
            Some("ZXCVBN90")
        );
        // Sin sala viva con ese prefijo: no resuelve.
        assert_eq!(resolve_alias("QW7GHK", std::iter::empty()), None);
        // Dos salas con el mismo prefijo de 6: ambiguo.
        assert_eq!(
            resolve_alias("QW7GHK", ["QW7GHK42", "QW7GHK99"].into_iter()),
            None
        );
        // Sala persistida con código de 6 (versión anterior): exacta.
        assert_eq!(
            resolve_alias("QW7GHK", ["QW7GHK"].into_iter()).as_deref(),
            Some("QW7GHK")
        );
    }
}
