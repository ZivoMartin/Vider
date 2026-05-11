use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Mutex, time::sleep};

use crate::hub::{self, Hub};

type NodeId = u64;

const FIRST_FRAME: usize = 1;
const FPS: u64 = 60;
const RGBA_HEADER_LEN: usize = size_of::<usize>() * 2;

#[derive(Deserialize)]
#[allow(dead_code)]
struct Frame {
    dims: (usize, usize),
    frame: Vec<u8>,
    id: usize,
    node: NodeId,
    n: u32,
}

pub async fn frame_unifier(hub: Arc<Mutex<Hub>>) -> Result<u32> {
    let mut completed = 0;
    let mut map = HashMap::<usize, Vec<Frame>>::new();
    let mut cursor = FIRST_FRAME;
    let mut frame_receiver = hub.lock().await.subscribe(&hub::FROM_STREAMER, 100);

    loop {
        match frame_receiver.recv().await {
            Some(frame) => {
                let s = String::from_utf8(frame.as_ref().to_vec())
                    .context("Payload contains some non-ut8 characters.")?;

                let Ok(frame) = serde_json::from_str::<Frame>(&s) else {
                    bail!("Failed to deserialize the frame from: {s}")
                };

                let n = frame.n;

                match map.entry(frame.id) {
                    Entry::Occupied(mut entry) => {
                        entry.get_mut().push(frame);
                    }
                    Entry::Vacant(entry) => {
                        entry.insert(vec![frame]);
                    }
                }

                let old_cursor = cursor;
                while let Some(frames) = map.get_mut(&cursor)
                    && frames.len() == n as usize
                {
                    println!("Frame {cursor} is ready");
                    cursor += 1;
                    let Frame {
                        frame: mut unified, ..
                    } = frames.pop().context("Frame buffer is empty.")?;

                    for f in frames {
                        for i in RGBA_HEADER_LEN..unified.len() {
                            if unified[i] != f.frame[i] && f.frame[i] == 0 {
                                completed += 1;
                            }
                            unified[i] |= f.frame[i]
                        }
                    }

                    if let Err(e) = hub
                        .lock()
                        .await
                        .clone_send(Arc::new(unified), &hub::FROM_BACKEND)
                    {
                        eprintln!("Failed to forward frame: {e}")
                    };

                    sleep(Duration::from_millis(1000 / FPS)).await;
                }

                for finished in old_cursor..cursor {
                    map.remove(&finished);
                }
            }
            None => break,
        }
    }
    Ok(completed)
}
