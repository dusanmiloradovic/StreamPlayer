use crate::constants::TARGET_LATENCY_SECS;
use crate::stream_player::PlayerStatus;
use crate::streamer::mixer::{MixerCommand, MixerShared, MixerStreamerElement};
use crate::streamer::{ControlHandle, ControlHandleTrait, StreamErr};
use crossbeam_channel::Sender;
use ringbuf::traits::{Observer, Producer, Split};
use ringbuf::{HeapCons, HeapRb};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize};
use std::sync::{Arc, Mutex, mpsc};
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
            let mut offset = 0;
            while offset < samples.len() && !ff.load(Acquire) {
                let pushed = producer.push_slice(&samples[offset..]);
                if pushed == 0 {
                    if !producer.read_is_held() {
                        return;
                    }
                    thread::sleep(Duration::from_millis(5));
                    continue;
                }
                offset += pushed;
                ix.fetch_add(pushed, AcqRel);
                ss.send(slot).unwrap_or(());
            }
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
    command_tx: Sender<MixerCommand>,
) -> Result<(Vec<ChildChannel>, Vec<ControlHandle>, Vec<MixerCommand>), StreamErr> {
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
    let mut future_commands = Vec::new();
    let exist_empty_durs = streamer_elements
        .iter()
        .filter(|s| s.streamer.control_handle().get_duration().is_none())
        .count()
        != 0;
    if exist_empty_durs && start_media_time != Duration::ZERO {
        return Err(StreamErr::SeekNotSupported); //having the start_media_time >0 means we seek the children in mixer, and that is not supported without duration
    }
    for (s, w) in streamer_elements
        .iter()
        .zip(streamer_elements_weights.iter())
    {
        let duration = s
            .streamer
            .control_handle()
            .get_duration()
            .unwrap_or_else(|| Duration::MAX);
        if s.pos != Duration::ZERO && duration == Duration::MAX {
            return Err(StreamErr::SeekNotSupported); // no duration and seek position in streamer
        }
        let mut play = start_media_time == Duration::ZERO || duration == Duration::MAX;
        let mut seek = Duration::ZERO;
        if !play && start_media_time != Duration::ZERO {
            if start_media_time >= s.pos && start_media_time <= (s.pos + duration) {
                play = true;
                seek = s.pos - start_media_time;
            }
        }
        if play {
            // for now this is how it was before, we need to filter and seek
            let (child, control) = play_child(
                sync_sender.clone(),
                s,
                &Arc::clone(w),
                player_status.clone(),
                0,
                ret.len(),
            );
            if seek != Duration::ZERO {
                control.seek(seek)?;
            }
            ret.push(child);
            controls.push(control);
        } else if start_media_time > s.pos + duration {
            continue; // passed the time of playing don't do anything
        } else if start_media_time < s.pos {
            let streamer = s.streamer.get_copy()?;
            let c = MixerCommand::ScheduleAddChild(streamer, w.load(Relaxed), s.pos);
            future_commands.push(c);
        }
    }
    shared.playing.store(true, Relaxed);
    Ok((ret, controls, future_commands))
}
