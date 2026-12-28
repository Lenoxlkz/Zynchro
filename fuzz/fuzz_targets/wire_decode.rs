#![no_main]
//! Fuzz del decodificador de wire Zynchro: frames protobuf malformados al
//! `decode_request` + decodificación de cada payload típico. El objetivo
//! es que NUNCA panickee ni se cuelgue: cualquier entrada basura debe
//! dar `Err` limpio o un `Ok` bien formado. Ronda 15.
use libfuzzer_sys::fuzz_target;
use prost::Message as _;
use bytes::Bytes;
use zynchro::wire::{self, pb};

fuzz_target!(|data: &[u8]| {
    // 1) Envelope completo malformado (wire-level).
    let Ok(decoded) = wire::decode_request(Bytes::copy_from_slice(data)) else {
        return;
    };
    // 2) Payload como cada mensaje típico del protocolo: si el envelope
    //    decodifica, el payload (bytes arbitrarios) no debe panickear a
    //    los decoders de prost ni a los decode_* de alto nivel.
    let _ = decoded.decode_payload::<pb::JoinRoomPayload>();
    let _ = decoded.decode_payload::<pb::CreateRoomPayload>();
    let _ = decoded.decode_payload::<pb::SuggestTrackPayload>();
    let _ = decoded.decode_playback_action();
    let _ = decoded.decode_client_capabilities();
    let _ = decoded.decode_payload::<pb::ApproveJoinPayload>();
    let _ = decoded.decode_payload::<pb::RejectJoinPayload>();
    let _ = decoded.decode_payload::<pb::KickUserPayload>();
    let _ = decoded.decode_payload::<pb::TransferHostPayload>();
    let _ = decoded.decode_payload::<pb::LeaveRoomPayload>();
    let _ = decoded.decode_payload::<pb::ApproveSuggestionPayload>();
    let _ = decoded.decode_payload::<pb::RejectSuggestionPayload>();
    let _ = decoded.decode_payload::<pb::PingPayload>();
    let _ = decoded.decode_payload::<pb::BufferReadyPayload>();
    let _ = decoded.decode_payload::<pb::SyncStatePayload>();
    let _ = decoded.decode_payload::<pb::ReconnectPayload>();
    // 3) Compresión: envelope con compressed=true reconstruido a partir
    //    del payload fuzzed (gzip potencialmente inválido).
    if !data.is_empty() {
        let env = pb::Envelope {
            r#type: "playback_action".into(),
            payload: Bytes::from(data[..(data.len() / 4).max(1)].to_vec()),
            compressed: true,
            request_id: data[0] as u64,
        };
        let _ = wire::decode_request(env.encode_to_vec().into());
    }
});
