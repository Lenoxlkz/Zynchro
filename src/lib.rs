pub mod config;
pub mod migrate;
pub mod model;
pub mod policy;
pub mod store;
pub mod validation;
pub mod wire;

pub mod client;
pub mod http;
pub mod lifecycle;
pub mod playback;
pub mod rooms;
pub mod server;

// Puente BitChord: códigos compartidos, modelos JSON y adaptador de protocolo.
pub mod bitchord;
pub mod bitchord_api;
pub mod codes;

// Puente Mochy (l2g): adaptador del protocolo listen 2gather.
pub mod mochy_api;

mod websocket;

mod persistence;
