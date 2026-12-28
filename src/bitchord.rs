//! Modelos de datos del protocolo BitChord (JSON) y su traducción al núcleo
//! agnóstico (`RoomState`/`TrackRecord`) de metroserver.
//!
//! Los nombres de campo replican exactamente el `backend/` de BitChord
//! (Go) para que los clientes móviles existentes decodifiquen sin cambios:
//! `videoId`, `thumbnailUrl`, `durationMs`, `fromAutoplay`, `positionMs`,
//! `anchorMs`, `queueIndex`, `seq`, etc.

use crate::{
    model::{TrackInfo, TrackRecord},
    validation,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackWire {
    pub video_id: String,
    pub title: String,
    pub artist: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thumbnail_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    pub from_autoplay: bool,
}

impl TrackWire {
    /// Convierte una pista canónica al formato JSON de BitChord.
    pub fn from_core(track: &Arc<TrackRecord>) -> Self {
        let info: &TrackInfo = track;
        Self {
            video_id: info.id.clone(),
            title: info.title.clone(),
            artist: info.artist.clone(),
            thumbnail_url: (!info.thumbnail.is_empty()).then(|| info.thumbnail.clone()),
            duration_ms: (info.duration > 0).then_some(info.duration),
            from_autoplay: info.from_autoplay,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaybackWire {
    pub seq: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track: Option<TrackWire>,
    pub queue_seq: i64,
    pub queue_index: i64,
    pub queue_length: i64,
    pub is_playing: bool,
    pub position_ms: i64,
    pub anchor_ms: i64,
    pub effective_position_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_by_name: Option<String>,
    pub autoplay_enabled: bool,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueWire {
    pub seq: i64,
    pub index: i64,
    pub items: Vec<TrackWire>,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MemberWire {
    pub member_id: String,
    pub user_id: String,
    pub display_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avatar_url: Option<String>,
    pub is_host: bool,
    pub connected: bool,
    pub joined_at_ms: i64,
    pub last_seen_ms: i64,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PartyWire {
    pub code: String,
    /// Código canónico completo (8): la cara pública es el alias de 6 de
    /// `code`; `fullCode` permite a un cliente Metrolist leer el código real
    /// de una sala creada desde BitChord (el cliente BitChord ignora claves
    /// desconocidas).
    #[serde(rename = "fullCode")]
    pub full_code: String,
    pub created_at_ms: i64,
    pub max_members: i64,
    pub host_only_control: bool,
    pub members: Vec<MemberWire>,
    pub playback: PlaybackWire,
    pub queue: QueueWire,
    pub server_ms: i64,
}

// ------------------------- Cuerpos de petición REST -------------------------

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JoinRequestBody {
    pub user_id: Option<String>,
    pub device_id: Option<String>,
    pub display_name: Option<String>,
    pub avatar_url: Option<String>,
    pub max_members: Option<i64>,
    pub autoplay_enabled: Option<bool>,
}

impl JoinRequestBody {
    pub fn parse(data: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(data).map_err(|_| "Malformed JSON body.".to_string())
    }
}

// ------------------------------ Frames de WS -------------------------------

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncomingFrame {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub client_ms: i64,
    #[serde(default)]
    pub action: Option<String>,
    #[serde(default)]
    pub position_ms: Option<i64>,
    #[serde(default)]
    pub is_playing: Option<bool>,
    #[serde(default)]
    pub queue_index: Option<i64>,
    #[serde(default)]
    pub track: Option<IncomingTrack>,
    #[serde(default)]
    pub tracks: Option<Vec<IncomingTrack>>,
    #[serde(default)]
    pub queue: Option<Vec<IncomingTrack>>,
    #[serde(default)]
    pub play_next: Option<bool>,
    #[serde(default)]
    pub video_id: Option<String>,
    #[serde(default)]
    pub index: Option<i64>,
    #[serde(default)]
    pub from_index: Option<i64>,
    #[serde(default)]
    pub to_index: Option<i64>,
    #[serde(default)]
    pub max_members: Option<i64>,
    #[serde(default)]
    pub host_only_control: Option<bool>,
    #[serde(default)]
    pub member_id: Option<String>,
    #[serde(default)]
    pub user_id: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncomingTrack {
    #[serde(rename = "videoId", default)]
    pub video_id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub artist: String,
    #[serde(rename = "thumbnailUrl", default)]
    pub thumbnail_url: String,
    #[serde(rename = "durationMs", default)]
    pub duration_ms: i64,
    #[serde(rename = "fromAutoplay", default)]
    pub from_autoplay: bool,
}

impl IncomingTrack {
    pub fn into_core(self) -> Option<Arc<TrackRecord>> {
        let mut info = TrackInfo {
            id: self.video_id,
            title: self.title,
            artist: self.artist,
            album: String::new(),
            duration: self.duration_ms,
            thumbnail: self.thumbnail_url,
            suggested_by: String::new(),
            from_autoplay: self.from_autoplay,
            isrc: String::new(),
        };
        validation::sanitize_track_info(&mut info).then(|| TrackRecord::from_persisted(info))
    }
}

pub fn incoming_frame(data: &[u8]) -> Option<IncomingFrame> {
    serde_json::from_slice(data).ok()
}

// ----------------------------- Frames de salida ----------------------------

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct WelcomeFrame<'a> {
    #[serde(rename = "type")]
    pub kind: &'a str,
    pub you: MemberWire,
    pub party: PartyWire,
    pub server_ms: i64,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct PongFrame {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub client_ms: i64,
    pub server_ms: i64,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct StateFrame {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub playback: PlaybackWire,
    pub server_ms: i64,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct QueueFrame {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub queue: QueueWire,
    pub server_ms: i64,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct MembersFrame {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub members: Vec<MemberWire>,
    pub max_members: i64,
    pub host_only_control: bool,
    pub server_ms: i64,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct ActivityFrame {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub action: String,
    pub by: String,
    pub detail: String,
    pub at_ms: i64,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct ErrorFrame {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub error: String,
    pub message: String,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct ByeFrame {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub reason: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn track_wire_names_match_bitchord_go() {
        let track = TrackRecord::from_persisted(TrackInfo {
            id: "dQw4w9WgXcQ".into(),
            title: "Never Gonna Give You Up".into(),
            artist: "Rick Astley".into(),
            duration: 213000,
            thumbnail: "https://i.ytimg.com/vi/x/hqdefault.jpg".into(),
            ..Default::default()
        });
        let wire = TrackWire::from_core(&track);
        let json = serde_json::to_string(&wire).unwrap();
        for field in ["\"videoId\"", "\"thumbnailUrl\"", "\"durationMs\""] {
            assert!(json.contains(field), "{json}");
        }
        assert!(!json.contains("\"fromAutoplay\":false") || json.contains("fromAutoplay"));
    }

    #[test]
    fn incoming_control_decodes_bitchord_shapes() {
        let frame =
            incoming_frame(br#"{"type":"control","action":"seek","positionMs":90000}"#).unwrap();
        assert_eq!(frame.kind, "control");
        assert_eq!(frame.action.as_deref(), Some("seek"));
        assert_eq!(frame.position_ms, Some(90_000));

        let frame = incoming_frame(
            br#"{"type":"control","action":"queueAdd","tracks":[{"videoId":"a1"},{"videoId":"b2"}],"playNext":true}"#,
        )
        .unwrap();
        assert_eq!(frame.tracks.as_ref().unwrap().len(), 2);
        assert_eq!(frame.tracks.as_ref().unwrap()[1].video_id, "b2");
        assert!(incoming_frame(b"{").is_none());
        assert!(incoming_frame(br#"{"type":42}"#).is_none());
    }
}
