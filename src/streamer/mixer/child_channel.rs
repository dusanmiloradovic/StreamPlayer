use crate::constants::TARGET_LATENCY_SECS;
use crate::stream_player::PlayerStatus;
use crate::streamer::mixer::{MixerCommand, MixerShared, MixerStreamerElement};
use crate::streamer::{ControlHandle, ControlHandleTrait, StreamErr};
use crossbeam_channel::Sender;
use ringbuf::traits::{Consumer, Producer, Split};
use ringbuf::{HeapCons, HeapRb};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize};
use std::sync::{mpsc, Arc, Mutex};
use std::sync::mpsc::SyncSender;
use std::thread;
use std::time::Duration;

pub(crate) struct ChildChannel {
    pub consumer: HeapCons<f32>, // = CachingCons<Arc<HeapRb<f32>>>
    pub weight: Arc<AtomicU32>,
    pub index: Arc<AtomicUsize>,
    pub finished: Arc<AtomicBool>,
}

pub fn play_child(
    sync_sender: Sender<usize>,
    sref: &MixerStreamerElement,
    w: &Arc<AtomicU32>,
    player_status: PlayerStatus,
    start_ix: usize,
    slot: usize,
) -> (ChildChannel, ControlHandle) {
    let mut s = sref.streamer.get_copy().unwrap();
    let index = Arc::new(AtomicUsize::new(start_ix));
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
            ix.fetch_add(samples.len(), AcqRel);
            ss.send(slot).unwrap_or(());
        } // should I mark the stream as stopped?
    });
    (
        ChildChannel {
            consumer,
            weight: Arc::clone(w),
            index,
            finished,
        },
        control,
    )
}

pub fn play_children(
    sync_sender: Sender<usize>,
    player_status: PlayerStatus,
    start_media_time: Duration,
    // This is the key, when doing initial play, this is 0, it starts from the beginning (of media time)
    // when doing rewind and seek, we get this time, and only play streams that start after that time and
    // don't end before it
    // all after that we schedule to run fully, the ones we play now we have to seek forward for diff
    shared_handle: Arc<Mutex<MixerShared>>,
    command_tx: Sender<MixerCommand>
) -> Result<(Vec<ChildChannel>, Vec<ControlHandle>), StreamErr> {
    let mut shared = shared_handle.lock().unwrap();

    let streamer_elements = {
        shared.command_tx = Some(command_tx);
        shared.sync_sender = Some(sync_sender.clone());
        shared.player_status = Some(player_status.clone());
        &shared.streamer_elements.lock().unwrap()
    };
    let streamer_elements_weights = shared.weights.lock().unwrap();

    // TODO this is unfiltered version, finish the filtering
    let mut ret = Vec::new();
    let mut controls = Vec::new();
    let exist_empty_durs = streamer_elements
        .iter()
        .filter(|s| s.streamer.control_handle().get_duration().is_none())
        .count()
        != 0;
    if exist_empty_durs && start_media_time !=Duration::from_millis(0){
        return Err(StreamErr::SeekNotSupported);//having the start_media_time >0 means we seek the children in mixer, and that is not supported without duration
    }
    for (sref, w) in streamer_elements
        .iter()
        .zip(streamer_elements_weights.iter())
    {
        let duration = sref.streamer.control_handle().get_duration();
        // for now this is how it was before, we need to filter and seek
        let (child, control) = play_child(
            sync_sender.clone(),
            sref,
            &Arc::clone(w),
            player_status.clone(),
            0,
            ret.len(),
        );
        ret.push(child);
        controls.push(control);
    }
    shared.playing.store(true, Relaxed);
    Ok((ret, controls))
}
