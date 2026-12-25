//! Códigos de sala compartida Metrolist ↔ BitChord ↔ Mochy: un código
//! canónico por sala, dos caras públicas según el protocolo de entrada.
//!
//! Metrolist valida `^[A-Za-z0-9]{8}$` en el cliente (8 celdas al unirse),
//! BitChord `CODE_LENGTH = 6` (el input trunca a 6 y `doJoinOnServer`
//! rechaza cualquier otra longitud) y Mochy **filtra su input a dígitos**
//! (`CodeBoxes.kt`: `filter(Char::isDigit)`, 6 celdas). El código lo genera
//! el servidor en los tres, así que el puente genera **8 dígitos puros
//! canónicos** y publica a BitChord/Mochy el **alias de 6 = primeros 6
//! dígitos**: al ser numérico, el mismo código teclea igual en las tres
//! apps. El propio input de BitChord ya trunca a 6 un código de 8
//! mecanografiado, de modo que el prefijo es exactamente lo que le llega al
//! servidor cuando alguien comparte el código Metrolist a mano.
//!
//! BitChord normaliza (`O→0`, `I/L→1`, mayúsculas); Metrolist solo fuerza
//! mayúsculas; Mochy no admite letras. La resolución de un alias de 6
//! exige prefijo único entre las salas vivas; la creación de salas rechaza
//! candidatos cuyo alias de 6 choque con una sala viva.

/// Alfabeto de generación: **solo dígitos**. Mochy filtra su input con
/// `isDigit` (CodeBoxes.kt) y su servidor local genera 6 dígitos puros; un
/// código numérico también es válido en Metrolist (8 alfanuméricos) y en
/// BitChord (6 alfanuméricos), así que los dígitos son el subconjunto
/// universal de las tres apps: una misma sala comparte código tal cual.
pub const CODE_ALPHABET: &str = "1234567890";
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
    fn codigo_generado_es_solo_digitos() {
        for _ in 0..100 {
            let code = generate_code();
            assert!(is_valid_code(&code), "{code}");
            // Subconjunto universal: Mochy filtra su input a dígitos, así
            // que el código comparte tal cual entre las tres apps.
            assert!(
                code.chars().all(|c| c.is_ascii_digit()),
                "{code} debe ser solo dígitos"
            );
            assert_eq!(code.len(), CODE_LENGTH);
        }
    }

    #[test]
    fn alias_de_canonico_es_prefijo_de_seis() {
        let code = "12345678";
        assert_eq!(alias_of(code), "123456");
        // Un código más corto (no debería existir) no se corta en exceso.
        assert_eq!(alias_of("1234"), "1234");
    }

    #[test]
    fn valida_canonico_de_ocho_y_alias_de_seis() {
        assert!(is_valid_code("12345678"));
        assert!(is_valid_code("123456"));
        assert!(!is_valid_code("12345"));
        assert!(!is_valid_code("123456789"));
        // Letras: válidas en el alfabeto laxo de entrada normalizada pero
        // no en el de generación (solo dígitos).
        assert!(!is_valid_code("Q12345"));
    }

    #[test]
    fn resuelve_alias_de_seis_por_prefijo_unico() {
        // Alias de 6 → prefijo único.
        assert_eq!(
            resolve_alias("123456", ["12345678", "23456780"].into_iter()).as_deref(),
            Some("12345678")
        );
        // Canónico de 8 directo.
        assert_eq!(
            resolve_alias("23456780", ["12345678", "23456780"].into_iter()).as_deref(),
            Some("23456780")
        );
        // Sin sala viva con ese prefijo: no resuelve.
        assert_eq!(resolve_alias("123456", std::iter::empty()), None);
        // Dos salas con el mismo prefijo de 6: ambiguo.
        assert_eq!(
            resolve_alias("123456", ["12345678", "12345699"].into_iter()),
            None
        );
        // Sala persistida con código de 6 (versión anterior): exacta.
        assert_eq!(
            resolve_alias("123456", ["123456"].into_iter()).as_deref(),
            Some("123456")
        );
    }

    #[test]
    fn resuelve_codigo_con_relleno_de_ceros() {
        // Truco «00» de BitChord→Metrolist: el 8 con relleno cae en la sala
        // cuyo alias de 6 es su prefijo.
        assert_eq!(
            resolve_alias("12345600", ["12345678"].into_iter()).as_deref(),
            Some("12345678")
        );
        // Un 8 con «00» que sí es una sala exacta gana sobre el strip.
        assert_eq!(
            resolve_alias("12345600", ["12345600", "12345678"].into_iter()).as_deref(),
            Some("12345600")
        );
        // Con dígitos puros el relleno final es literal: un 8 real puede
        // terminar en 00 y ser la sala exacta.
        assert_eq!(resolve_alias("8765400", std::iter::empty()), None);
    }
}
