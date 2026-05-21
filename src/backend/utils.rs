use std::io::Cursor;

use anyhow::{Result, bail};
use jpeg_decoder::Decoder;

pub fn rgb_to_rgba(rgb: Vec<u8>) -> Vec<u8> {
    let pixels = rgb.len() / 3;

    let mut rgba = vec![0u8; pixels * 4];

    let mut src = 0;
    let mut dst = 0;

    while src < rgb.len() {
        rgba[dst] = rgb[src];
        rgba[dst + 1] = rgb[src + 1];
        rgba[dst + 2] = rgb[src + 2];
        rgba[dst + 3] = 255;

        src += 3;
        dst += 4;
    }

    rgba
}

pub fn decode_jpg(frame: Vec<u8>) -> (Vec<u8>, usize, usize) {
    let mut decoder = Decoder::new(Cursor::new(frame));

    let pixels = rgb_to_rgba(decoder.decode().unwrap());
    let info = decoder.info().unwrap();

    (pixels, info.width as usize, info.height as usize)
}

pub fn decode_packet<Header, const HEADER_LENGTH: usize>(
    mut packet: Vec<u8>,
) -> Result<(Header, Vec<u8>)>
where
    Header: From<[u8; HEADER_LENGTH]>,
{
    if packet.len() < HEADER_LENGTH {
        bail!(
            "Packet length is {} but should be at least {} bytes long.",
            packet.len(),
            HEADER_LENGTH
        );
    }

    let frame = packet.split_off(HEADER_LENGTH);
    let Ok(header_bytes) = <[u8; HEADER_LENGTH]>::try_from(packet) else {
        unreachable!("Length already checked");
    };

    let header = Header::from(header_bytes);

    Ok((header, frame))
}
