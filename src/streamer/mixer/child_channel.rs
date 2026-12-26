use crate::constants::TARGET_LATENCY_SECS;
use crate::stream_player::PlayerStatus;
use crate::streamer::ControlHandle;
use crate::streamer::mixer::MixerStreamerElement;
use arc_swap::{ArcSwap, ArcSwapAny};
use crossbeam_channel::Sender;
use ringbuf::storage::Heap;
use ringbuf::traits::{Producer, Split};
use ringbuf::{CachingCons, HeapCons, HeapRb, SharedRb};
use std::sync::atomic::Ordering::{AcqRel, Acquire};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64};
use std::sync::{Arc, mpsc};
use std::thread;

pub struct ChildChannel {
    pub consumer: HeapCons<f32>, // = CachingCons<Arc<HeapRb<f32>>>
    pub weight: Arc<AtomicU32>,
    pub index: Arc<AtomicU64>,
    pub finished: Arc<AtomicBool>,
    pub control: ControlHandle,
}

pub fn play_child(
    sync_sender: Sender<usize>,
    sref: &MixerStreamerElement,
    w: &Arc<AtomicU32>,
    player_status: PlayerStatus,
    start_ix: u64,
    slot: usize,
) -> ChildChannel {
    let mut s = sref.streamer.get_copy().unwrap();
    let index = Arc::new(AtomicU64::new(start_ix));
    //if we add the new stream in the middle of mixer play, we start from minimum received
    // index, so it doesn't block the mixer
    let target_latency_secs = TARGET_LATENCY_SECS;
    let raw_size = (player_status.device_output_info.sample_rate as f32
        * player_status.device_output_info.channels as f32
        * target_latency_secs) as usize;
    let ring_size = raw_size.next_power_of_two();
    let (mut producer, consumer) = HeapRb::<f32>::new(ring_size).split();

    let finished = s.control_handle().finished;
    let control = s.control_handle();
    let ff = Arc::clone(&finished);
    let ix = Arc::clone(&index);
    let ss = sync_sender.clone();

    let (inner_sender, inner_receiver) = mpsc::sync_channel::<Vec<f32>>(8);
    s.play(player_status, inner_sender);
    thread::spawn(move || {
        while let Ok(samples) = inner_receiver.recv()
            && !ff.load(Acquire)
        {
            producer.push_slice(&samples);
            ix.fetch_add(samples.len() as u64, AcqRel);
            ss.send(slot).unwrap_or(());
        } // should I mark the stream as stopped?
    });
    ChildChannel {
        consumer,
        weight: Arc::clone(w),
        index,
        finished,
        control,
    }
}

